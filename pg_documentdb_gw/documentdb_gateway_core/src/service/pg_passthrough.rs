/*-------------------------------------------------------------------------
 * Copyright (c) Microsoft Corporation.  All rights reserved.
 *
 * SPDX-License-Identifier: MIT
 *
 * documentdb_gateway_core/src/service/pg_passthrough.rs
 *
 *-------------------------------------------------------------------------
 */

//! Unified-port front-end protocol discrimination and PostgreSQL passthrough.
//!
//! The gateway historically speaks only the MongoDB wire protocol. This module
//! lets one listening port serve both MongoDB clients and native PostgreSQL
//! clients (psql, libpq, JDBC, ...): on each accepted TCP connection the first
//! bytes are `peek`ed (non-destructively) and classified. PostgreSQL traffic is
//! relayed byte-for-byte to the backend PostgreSQL server — authentication,
//! TLS, SQL and the DocumentDB extension all stay exactly where they already
//! are, inside PostgreSQL. MongoDB traffic is left completely untouched and
//! continues down the existing `GatewayRuntime::serve` path.
//!
//! Design constraints honoured here:
//!
//! * **MongoDB behaviour is unchanged.** Detection is a pure `peek`: no bytes
//!   are consumed, so the MongoDB reader sees the identical stream it always
//!   has. A connection is classified as PostgreSQL only when the header
//!   *unambiguously* matches a PostgreSQL startup/cancel/SSL/GSSENC packet;
//!   everything else defaults to MongoDB.
//! * **No new port, no port conflict.** PostgreSQL passthrough is an outbound
//!   client connection to the backend PostgreSQL server. It never binds a
//!   socket, so any number of gateway instances sharing the unified port via
//!   `SO_REUSEPORT` can each relay PG sessions independently.
//! * **Connection admission is shared.** The caller has already acquired a
//!   `TrackedPermit`; the permit is held for the lifetime of the passthrough
//!   session exactly as it is for a MongoDB session.

use std::{io, path::Path, time::Duration};

use tokio::{
    io::{copy_bidirectional, AsyncRead, AsyncWrite},
    net::{TcpStream, UnixStream},
    time::timeout,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::error::{DocumentDBError, Result};

/// How long to wait for the first bytes of a connection before giving up on
/// protocol detection. Mirrors the gateway's TLS peek budget: a client that
/// connects but never sends anything should not pin a task forever.
const PROTOCOL_PEEK_TIMEOUT: Duration = Duration::from_secs(5);

/// PostgreSQL protocol version 3.0 startup code (`0x00 03 00 00`).
const PG_PROTOCOL_V3: u32 = 196_608;
/// PostgreSQL CancelRequest code (`0x04 d2 16 2e`).
const PG_CANCEL_REQUEST: u32 = 808_771_02;
/// PostgreSQL SSLRequest code (`0x04 d2 16 2f`).
const PG_SSL_REQUEST: u32 = 808_771_03;
/// PostgreSQL GSSENCRequest code (`0x04 d2 16 30`).
const PG_GSSENC_REQUEST: u32 = 808_771_04;

/// The outcome of inspecting the first bytes of a client connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrontendProtocol {
    /// MongoDB wire protocol (the historical, default path).
    MongoDb,
    /// Native PostgreSQL wire protocol — relay to the backend server.
    PostgreSql,
}

/// The backend target a PostgreSQL session is relayed to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PgBackendTarget {
    /// A TCP `host:port` backend.
    Tcp(String, u16),
    /// A Unix-domain socket backend (`<dir>/.s.PGSQL.<port>`).
    Unix(String, u16),
}

impl PgBackendTarget {
    /// Resolves the backend address from the setup configuration's PostgreSQL
    /// host and port.
    ///
    /// A host that looks like an absolute path is treated as the directory
    /// holding PostgreSQL's Unix-domain socket, matching `tokio-postgres` /
    /// libpq semantics (`host=/tmp` → `/tmp/.s.PGSQL.<port>`). Every other
    /// value is treated as a TCP hostname/IP. This is deliberately the same
    /// field the gateway connection pool uses, so a unified-port PG session
    /// reaches the *same* backend the gateway itself talks to.
    #[must_use]
    pub fn from_host_port(host: &str, port: u16) -> Self {
        if host.starts_with('/') {
            Self::Unix(host.trim_end_matches('/').to_owned(), port)
        } else {
            Self::Tcp(host.to_owned(), port)
        }
    }

    /// The socket path used for a Unix-domain backend. Trailing slashes on
    /// the directory are collapsed so `/tmp/` and `/tmp` resolve identically.
    #[must_use]
    pub fn unix_socket_path(dir: &str, port: u16) -> String {
        format!("{}/.s.PGSQL.{port}", dir.trim_end_matches('/'))
    }

    /// Human-readable endpoint for logs, without leaking credentials.
    #[must_use]
    pub fn display(&self) -> String {
        match self {
            Self::Tcp(host, port) => format!("{host}:{port}"),
            Self::Unix(dir, port) => Self::unix_socket_path(dir, *port),
        }
    }
}

/// Classifies a peeked header as MongoDB or PostgreSQL.
///
/// A PostgreSQL front-end always opens with one of four packets, each a
/// big-endian `int32` length followed by a big-endian `int32` code:
///
/// | Packet | Length | Code |
/// |---|---|---|
/// | StartupMessage (v3) | 8..N | `196608` |
/// | CancelRequest | 16 | `80877102` |
/// | SSLRequest | 8 | `80877103` |
/// | GSSENCRequest | 8 | `80877104` |
///
/// MongoDB's first message is a small-endian `int32` messageLength followed by
/// requestID / responseTo / opCode. Requiring the big-endian length to be
/// within a sane startup range *and* the code to be one of the four PG magic
/// values makes a false positive astronomically unlikely while keeping the
/// check to a fixed 8-byte read. Anything that does not match is MongoDB.
#[must_use]
pub fn classify(header: &[u8]) -> FrontendProtocol {
    if header.len() < 8 {
        return FrontendProtocol::MongoDb;
    }
    let length = u32::from_be_bytes([header[0], header[1], header[2], header[3]]);
    // PostgreSQL StartupMessage length includes itself and realistically sits
    // well below 10 KiB; SSL/Cancel/GSSENC are 8 or 16 bytes.
    if !(8..=10_240).contains(&length) {
        return FrontendProtocol::MongoDb;
    }
    let code = u32::from_be_bytes([header[4], header[5], header[6], header[7]]);
    if matches!(
        code,
        PG_PROTOCOL_V3 | PG_CANCEL_REQUEST | PG_SSL_REQUEST | PG_GSSENC_REQUEST
    ) {
        FrontendProtocol::PostgreSql
    } else {
        FrontendProtocol::MongoDb
    }
}

/// Peeks the first bytes of a TCP connection and classifies the front-end
/// protocol without consuming any data.
///
/// # Errors
///
/// Returns an error if the peer closes before sending anything or the peek
/// exceeds [`PROTOCOL_PEEK_TIMEOUT`].
pub async fn detect(
    stream: &TcpStream,
    connection_id: Uuid,
) -> Result<FrontendProtocol> {
    let mut header = [0_u8; 8];
    let deadline = timeout(PROTOCOL_PEEK_TIMEOUT, async {
        loop {
            match stream.peek(&mut header).await {
                Ok(0) => {
                    return Err(DocumentDBError::internal_error(
                        "Connection closed before protocol detection".to_owned(),
                    ));
                }
                Ok(len) if len >= 8 => return Ok(()),
                Ok(_) => {
                    // Partial header: the client may still be sending. Yield
                    // briefly instead of spinning on a busy peek.
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                Err(error) => return Err(error.into()),
            }
        }
    })
    .await;

    match deadline {
        Ok(result) => {
            result?;
            let protocol = classify(&header);
            tracing::debug!(
                activity_id = connection_id.to_string().as_str(),
                protocol = ?protocol,
                "Front-end protocol detected"
            );
            Ok(protocol)
        }
        Err(_elapsed) => {
            tracing::warn!(
                activity_id = connection_id.to_string().as_str(),
                "Protocol detection timed out after {}s",
                PROTOCOL_PEEK_TIMEOUT.as_secs()
            );
            Err(DocumentDBError::internal_error(
                "Timeout detecting front-end protocol".to_owned(),
            ))
        }
    }
}

/// Establishes an outbound connection to the backend PostgreSQL server.
async fn connect_backend(
    target: &PgBackendTarget,
    connection_id: Uuid,
) -> Result<Box<dyn AsyncDuplex>> {
    match target {
        PgBackendTarget::Tcp(host, port) => {
            let stream = TcpStream::connect((host.as_str(), *port)).await.map_err(|error| {
                tracing::error!(
                    activity_id = connection_id.to_string().as_str(),
                    backend = target.display().as_str(),
                    "Failed to connect to backend PostgreSQL (TCP): {error}"
                );
                DocumentDBError::internal_error(format!(
                    "Failed to connect to backend PostgreSQL at {}: {error}",
                    target.display()
                ))
            })?;
            stream.set_nodelay(true).ok();
            Ok(Box::new(stream))
        }
        PgBackendTarget::Unix(dir, port) => {
            let path = PgBackendTarget::unix_socket_path(dir, *port);
            let stream = UnixStream::connect(Path::new(&path)).await.map_err(|error| {
                tracing::error!(
                    activity_id = connection_id.to_string().as_str(),
                    backend = path.as_str(),
                    "Failed to connect to backend PostgreSQL (Unix socket): {error}"
                );
                DocumentDBError::internal_error(format!(
                    "Failed to connect to backend PostgreSQL at {path}: {error}"
                ))
            })?;
            Ok(Box::new(stream))
        }
    }
}

/// Trait alias expressed via a supertrait blanket impl: any type that is both
/// an async reader and writer (and Send/Unpin) can back a passthrough session.
trait AsyncDuplex: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> AsyncDuplex for T {}

/// Relays a native PostgreSQL front-end session to the backend server
/// byte-for-byte until either side closes or the gateway shuts down.
///
/// The caller must have `peek`ed a PostgreSQL header first (see [`detect`]);
/// peek does not consume bytes, so the startup packet is forwarded intact.
///
/// # Errors
///
/// Returns an error if the backend cannot be connected or the relay fails.
/// A clean EOF on either side (normal psql disconnect) is a successful result.
pub async fn passthrough(
    mut client: TcpStream,
    target: &PgBackendTarget,
    connection_id: Uuid,
    shutdown: CancellationToken,
) -> Result<()> {
    let mut backend = connect_backend(target, connection_id).await?;
    let peer = client.peer_addr().ok();
    tracing::info!(
        activity_id = connection_id.to_string().as_str(),
        backend = target.display().as_str(),
        client = ?peer,
        "PostgreSQL passthrough session established"
    );

    let relay = async {
        copy_bidirectional(&mut client, &mut backend)
            .await
            .map(|(up, down)| (up, down))
    };

    let result = tokio::select! {
        result = relay => result,
        _ = shutdown.cancelled() => {
            tracing::debug!(
                activity_id = connection_id.to_string().as_str(),
                "PostgreSQL passthrough cancelled by gateway shutdown"
            );
            return Ok(());
        }
    };

    match result {
        Ok((client_to_backend, backend_to_client)) => {
            tracing::debug!(
                activity_id = connection_id.to_string().as_str(),
                bytes_up = client_to_backend,
                bytes_down = backend_to_client,
                "PostgreSQL passthrough session closed"
            );
            Ok(())
        }
        Err(error) => {
            // A reset peer (client killed psql, backend restarted) is a normal
            // end-of-session, not a gateway fault: log at debug and succeed.
            if is_benign_disconnect(&error) {
                tracing::debug!(
                    activity_id = connection_id.to_string().as_str(),
                    "PostgreSQL passthrough ended with a connection reset: {error}"
                );
                Ok(())
            } else {
                tracing::error!(
                    activity_id = connection_id.to_string().as_str(),
                    "PostgreSQL passthrough failed: {error}"
                );
                Err(DocumentDBError::internal_error(format!(
                    "PostgreSQL passthrough failed: {error}"
                )))
            }
        }
    }
}

/// Whether an I/O error is a benign transport teardown (not a relay fault).
fn is_benign_disconnect(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::UnexpectedEof
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn startup(protocol_code: u32, len: u32) -> Vec<u8> {
        let mut buf = Vec::with_capacity(8);
        buf.extend_from_slice(&len.to_be_bytes());
        buf.extend_from_slice(&protocol_code.to_be_bytes());
        buf
    }

    #[test]
    fn classifies_v3_startup_as_postgresql() {
        assert_eq!(
            classify(&startup(PG_PROTOCOL_V3, 200)),
            FrontendProtocol::PostgreSql
        );
    }

    #[test]
    fn classifies_cancel_ssl_gssenc_as_postgresql() {
        for code in [PG_CANCEL_REQUEST, PG_SSL_REQUEST, PG_GSSENC_REQUEST] {
            assert_eq!(
                classify(&startup(code, 8)),
                FrontendProtocol::PostgreSql,
                "code {code} must be recognised as PostgreSQL"
            );
        }
    }

    #[test]
    fn classifies_mongodb_op_msg_as_mongodb() {
        // OP_MSG (2013) little-endian header: length=60, requestID=1,
        // responseTo=0, opCode=2013.
        let mut header = Vec::new();
        header.extend_from_slice(&60_u32.to_le_bytes());
        header.extend_from_slice(&1_u32.to_le_bytes());
        header.extend_from_slice(&0_u32.to_le_bytes());
        header.extend_from_slice(&2013_u32.to_le_bytes());
        assert_eq!(classify(&header), FrontendProtocol::MongoDb);
    }

    #[test]
    fn classifies_mongodb_op_query_as_mongodb() {
        let mut header = Vec::new();
        header.extend_from_slice(&100_u32.to_le_bytes());
        header.extend_from_slice(&2_u32.to_le_bytes());
        header.extend_from_slice(&0_u32.to_le_bytes());
        header.extend_from_slice(&2004_u32.to_le_bytes()); // OP_QUERY
        assert_eq!(classify(&header), FrontendProtocol::MongoDb);
    }

    #[test]
    fn classifies_tls_client_hello_as_mongodb_path() {
        // TLS ClientHello: 0x16 0x03 0x01 ... — big-endian length is huge,
        // so it must not be mistaken for a PG packet; it stays on the path
        // that performs the gateway's own TLS termination.
        let header = [0x16, 0x03, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00];
        assert_eq!(classify(&header), FrontendProtocol::MongoDb);
    }

    #[test]
    fn short_or_unknown_headers_default_to_mongodb() {
        assert_eq!(classify(&[]), FrontendProtocol::MongoDb);
        assert_eq!(classify(&[0x00, 0x08, 0x00]), FrontendProtocol::MongoDb);
        // Plausible length but unknown code.
        assert_eq!(classify(&startup(999, 100)), FrontendProtocol::MongoDb);
        // PG code but implausible (too large) length.
        assert_eq!(
            classify(&startup(PG_PROTOCOL_V3, 100_000)),
            FrontendProtocol::MongoDb
        );
    }

    #[test]
    fn resolves_unix_and_tcp_backend_targets() {
        assert_eq!(
            PgBackendTarget::from_host_port("/tmp", 9712),
            PgBackendTarget::Unix("/tmp".to_owned(), 9712)
        );
        assert_eq!(
            PgBackendTarget::from_host_port("127.0.0.1", 5432),
            PgBackendTarget::Tcp("127.0.0.1".to_owned(), 5432)
        );
        assert_eq!(
            PgBackendTarget::unix_socket_path("/tmp/", 9712),
            "/tmp/.s.PGSQL.9712"
        );
    }

    /// Integration test: a fake backend echoes bytes with a fixed prefix, and
    /// a fake client sends a PG startup packet. Verifies that `passthrough`
    /// relays in both directions without consuming or corrupting the header.
    ///
    /// Uses a multi-thread runtime and an overall timeout so a scheduling or
    /// EOF-ordering mistake fails fast instead of hanging the test binary.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn relays_postgres_bytes_in_both_directions() {
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::TcpListener,
        };

        tokio::time::timeout(Duration::from_secs(10), async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let backend_addr = listener.local_addr().unwrap();

            let backend_task = tokio::spawn(async move {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = [0_u8; 8];
                sock.read_exact(&mut buf).await.unwrap();
                // Echo the startup header back, prefixed with a marker, then
                // close the write half so the relay sees EOF from the backend.
                sock.write_all(b"OK:").await.unwrap();
                sock.write_all(&buf).await.unwrap();
                sock.shutdown().await.unwrap();
            });

            // Confirm detection sees the same bytes the backend will receive.
            let startup_packet = startup(PG_PROTOCOL_V3, 8);
            assert_eq!(
                classify(&startup_packet),
                FrontendProtocol::PostgreSql,
                "test fixture must be a PG startup packet"
            );

            // Wire the client through the real passthrough to the backend. We
            // use a separate listener in front so passthrough owns a TcpStream.
            let front = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let front_addr = front.local_addr().unwrap();

            let relay_task = tokio::spawn(async move {
                let (sock, _) = front.accept().await.unwrap();
                let target = PgBackendTarget::Tcp(
                    backend_addr.ip().to_string(),
                    backend_addr.port(),
                );
                passthrough(
                    sock,
                    &target,
                    Uuid::new_v4(),
                    CancellationToken::new(),
                )
                .await
                .unwrap();
            });

            let mut front_client = TcpStream::connect(front_addr).await.unwrap();
            front_client.write_all(&startup_packet).await.unwrap();
            front_client.flush().await.unwrap();
            let mut echoed = [0_u8; 11];
            front_client.read_exact(&mut echoed).await.unwrap();
            assert_eq!(&echoed[..3], b"OK:");
            assert_eq!(&echoed[3..], &startup_packet[..]);

            // Close the client side too: `copy_bidirectional` completes only
            // once both directions observe EOF, so leaving the client open
            // here would keep the relay task alive indefinitely.
            front_client.shutdown().await.unwrap();
            drop(front_client);

            backend_task.await.unwrap();
            relay_task.await.unwrap();
        })
        .await
        .expect("passthrough relay test timed out");
    }
}
