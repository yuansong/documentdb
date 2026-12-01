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
//!   *unambiguously* matches a well-formed PostgreSQL startup/cancel/SSL/GSSENC
//!   packet; everything else defaults to MongoDB.
//! * **No new port, no port conflict.** PostgreSQL passthrough is an outbound
//!   client connection to the backend PostgreSQL server. It never binds a
//!   socket, so any number of gateway instances sharing the unified port via
//!   `SO_REUSEPORT` can each relay PG sessions independently.
//! * **Robust against hostile or stalled peers.** Protocol detection is
//!   event-driven (no busy polling), bounded by a deadline, and rejects
//!   malformed headers. Backend connects have a timeout, relay sessions have
//!   an idle timeout, and both directions are half-closed gracefully on
//!   shutdown so no task or file descriptor is held open indefinitely.
//! * **Connection admission is shared.** The caller acquires a
//!   `TrackedPermit` *after* successful protocol detection, so a peer that
//!   connects and never sends data cannot consume an admission slot. The
//!   permit is held for the session lifetime exactly as for a MongoDB session.

use std::{io, path::Path, time::Duration};

use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpStream, UnixStream},
    time::{timeout, Instant},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    configuration::POSTGRES_BACKEND_UDS_DIR,
    error::{DocumentDBError, Result},
};

/// How long to wait for the first bytes of a connection before giving up on
/// protocol detection. A client that connects but never sends anything must
/// not pin a task (or, after the fix, an admission permit) forever.
const PROTOCOL_PEEK_TIMEOUT: Duration = Duration::from_secs(5);

/// Maximum time to wait for the backend PostgreSQL server to accept a TCP or
/// Unix-socket connection. Without this bound a black-holed backend address
/// would keep the relay task alive until the OS TCP timeout (minutes).
const BACKEND_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Fallback idle timeout for relay sessions when callers pass `Duration::ZERO`
/// (the dynamic configuration's "disabled" sentinel). A long-lived `psql`
/// session must not be reaped aggressively, so this is deliberately generous;
/// operators can lower it via `socket_connection_idle_timeout_sec`.
const FALLBACK_IDLE_TIMEOUT: Duration = Duration::from_mins(30);

/// TCP keepalive settings applied to backend connections, mirroring the
/// client-facing listener (`TCP_KEEPALIVE_TIME_SECS` / `..._INTERVAL_SECS`).
const BACKEND_TCP_KEEPALIVE_TIME: Duration = Duration::from_mins(3);
const BACKEND_TCP_KEEPALIVE_INTERVAL: Duration = Duration::from_mins(1);

/// Size of the relay bounce buffers. 8 KiB matches the usual PostgreSQL
/// packet size closely enough while keeping per-session memory small.
const RELAY_BUFFER_SIZE: usize = 8 * 1024;

/// PostgreSQL protocol version 3.0 startup code (`0x00 03 00 00`).
const PG_PROTOCOL_V3: u32 = 196_608;
/// PostgreSQL CancelRequest code (`0x04 d2 16 2e`).
const PG_CANCEL_REQUEST: u32 = 80_877_102;
/// PostgreSQL SSLRequest code (`0x04 d2 16 2f`).
const PG_SSL_REQUEST: u32 = 80_877_103;
/// PostgreSQL GSSENCRequest code (`0x04 d2 16 30`).
const PG_GSSENC_REQUEST: u32 = 80_877_104;

/// Largest plausible StartupMessage length. A startup packet carries a handful
/// of `key\0value\0` pairs; 10 KiB is well above any real-world client while
/// keeping a malformed/hostile header from being treated as PG.
const MAX_STARTUP_LENGTH: u32 = 10_240;

/// Number of header bytes inspected to classify a front-end. Every PG front-end
/// packet starts with a big-endian `int32` length followed by a big-endian
/// `int32` code.
const HEADER_LEN: usize = 8;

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
    /// Builds the backend target for a PostgreSQL passthrough session.
    ///
    /// Every gateway→backend connection is pinned to a Unix-domain socket in
    /// [`POSTGRES_BACKEND_UDS_DIR`]; the configured host name is deliberately
    /// ignored so no backend traffic ever goes out over TCP. The port is still
    /// read from the setup configuration because PostgreSQL's socket file is
    /// named `.s.PGSQL.<port>` — this is the exact same socket the MongoDB
    /// request-execution connection pool uses, so a unified-port PG session
    /// reaches the identical backend the gateway itself talks to.
    #[must_use]
    pub fn uds(port: u16) -> Self {
        Self::Unix(POSTGRES_BACKEND_UDS_DIR.to_owned(), port)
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

/// The specific PostgreSQL front-end packet a header represents. Keeping this
/// separate from [`FrontendProtocol`] lets the relay apply the correct
/// lifecycle (e.g. CancelRequest is a one-shot packet that never receives a
/// response).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PgPacket {
    Startup,
    Cancel,
    SslRequest,
    GssEncRequest,
}

impl PgPacket {
    /// Whether this packet is a CancelRequest, which is fire-and-forget: the
    /// client sends 16 bytes and closes without expecting any response.
    const fn is_cancel(self) -> bool {
        matches!(self, Self::Cancel)
    }
}

/// Strictly classifies a peeked header.
///
/// A PostgreSQL front-end always opens with one of four packets, each a
/// big-endian `int32` length followed by a big-endian `int32` code:
///
/// | Packet | Length | Code |
/// |---|---|---|
/// | StartupMessage (v3) | 9..=10240 | `196608` |
/// | CancelRequest | exactly 16 | `80877102` |
/// | SSLRequest | exactly 8 | `80877103` |
/// | GSSENCRequest | exactly 8 | `80877104` |
///
/// Beyond matching the magic code, we require the length to be *consistent*
/// with that code. This is the key hardening over the original check: a stray
/// MongoDB message or a hostile payload that happens to carry a PG-looking
/// code but an implausible length is no longer misrouted to the backend PG
/// server (which would corrupt that client's session). MongoDB's first message
/// is a little-endian `int32` messageLength followed by requestID / responseTo
/// / opCode; for it to satisfy both the big-endian length and code constraints
/// with a matching exact length is not physically achievable for a well-formed
/// MongoDB message, so a match is unambiguous. Anything else is MongoDB.
fn classify_packet(header: &[u8]) -> Option<PgPacket> {
    if header.len() < HEADER_LEN {
        return None;
    }
    let length = u32::from_be_bytes([header[0], header[1], header[2], header[3]]);
    let code = u32::from_be_bytes([header[4], header[5], header[6], header[7]]);
    match code {
        PG_PROTOCOL_V3 if (9..=MAX_STARTUP_LENGTH).contains(&length) => Some(PgPacket::Startup),
        PG_CANCEL_REQUEST if length == 16 => Some(PgPacket::Cancel),
        PG_SSL_REQUEST if length == 8 => Some(PgPacket::SslRequest),
        PG_GSSENC_REQUEST if length == 8 => Some(PgPacket::GssEncRequest),
        _ => None,
    }
}

/// Classifies a peeked header as MongoDB or PostgreSQL.
///
/// Returns [`FrontendProtocol::PostgreSql`] only for a well-formed PG header;
/// everything else — including short, unknown, or malformed headers — is
/// MongoDB, preserving the historical default path.
#[must_use]
pub fn classify(header: &[u8]) -> FrontendProtocol {
    match classify_packet(header) {
        Some(_) => FrontendProtocol::PostgreSql,
        None => FrontendProtocol::MongoDb,
    }
}

/// Returns the PG packet type encoded in a peeked header, for callers that
/// need lifecycle-specific handling. `None` means "not a well-formed PG
/// header".
async fn packet_kind(stream: &TcpStream) -> Option<PgPacket> {
    let mut header = [0_u8; HEADER_LEN];
    match stream.peek(&mut header).await.ok()? {
        len if len >= HEADER_LEN => classify_packet(&header),
        _ => None,
    }
}

/// Peeks the first bytes of a TCP connection and classifies the front-end
/// protocol without consuming any data.
///
/// Detection is event-driven: `peek().await` suspends until the socket has
/// data, so an idle peer costs no CPU. Only a *partial* header (1-7 bytes)
/// takes a bounded 1 ms backoff, because `peek` does not consume bytes and an
/// immediate re-peek would otherwise busy-loop on a still-readable socket.
/// The whole operation is bounded by [`PROTOCOL_PEEK_TIMEOUT`].
///
/// # Errors
///
/// Returns an error if the peer closes before sending a complete header, if
/// peeking fails, or if the detection deadline expires. Callers should treat
/// these as "connection did not establish" (debug-level), not as gateway
/// faults — a port scanner or a closing health check is expected here.
pub async fn detect(stream: &TcpStream, connection_id: Uuid) -> Result<FrontendProtocol> {
    let mut header = [0_u8; HEADER_LEN];

    let read_header = async {
        loop {
            match stream.peek(&mut header).await {
                Ok(0) => {
                    return Err(DocumentDBError::internal_error(
                        "Connection closed before protocol detection".to_owned(),
                    ));
                }
                Ok(len) if len >= HEADER_LEN => return Ok(()),
                Ok(_) => {
                    // Partial header. `peek` does not consume, so the socket
                    // stays "readable" and an immediate re-peek would spin.
                    // A short bounded sleep yields until more bytes arrive;
                    // the outer deadline caps the total wait.
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                Err(error) => return Err(error.into()),
            }
        }
    };

    match timeout(PROTOCOL_PEEK_TIMEOUT, read_header).await {
        Ok(result) => {
            result?;
            let packet = classify_packet(&header);
            let protocol = if packet.is_some() {
                FrontendProtocol::PostgreSql
            } else {
                FrontendProtocol::MongoDb
            };
            tracing::debug!(
                activity_id = connection_id.to_string().as_str(),
                protocol = ?protocol,
                packet = ?packet,
                "Front-end protocol detected"
            );
            Ok(protocol)
        }
        Err(_elapsed) => {
            tracing::debug!(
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

/// Applies TCP options to a freshly established backend connection.
fn configure_backend_tcp(stream: &TcpStream) {
    let _ = stream.set_nodelay(true);
    let keepalive = socket2::TcpKeepalive::new()
        .with_time(BACKEND_TCP_KEEPALIVE_TIME)
        .with_interval(BACKEND_TCP_KEEPALIVE_INTERVAL);
    if let Err(error) = socket2::SockRef::from(stream).set_tcp_keepalive(&keepalive) {
        tracing::debug!("Could not set keepalive on backend TCP socket: {error}");
    }
}

/// Establishes an outbound connection to the backend PostgreSQL server.
///
/// Both TCP and Unix-socket connects are bounded by
/// [`BACKEND_CONNECT_TIMEOUT`] so an unreachable backend cannot pin the task.
async fn connect_backend(
    target: &PgBackendTarget,
    connection_id: Uuid,
) -> Result<Box<dyn AsyncDuplex>> {
    match target {
        PgBackendTarget::Tcp(host, port) => {
            let connect = timeout(
                BACKEND_CONNECT_TIMEOUT,
                TcpStream::connect((host.as_str(), *port)),
            )
            .await;
            let stream = match connect {
                Ok(Ok(stream)) => stream,
                Ok(Err(error)) => {
                    tracing::error!(
                        activity_id = connection_id.to_string().as_str(),
                        backend = target.display().as_str(),
                        "Failed to connect to backend PostgreSQL (TCP): {error}"
                    );
                    return Err(DocumentDBError::internal_error(format!(
                        "Failed to connect to backend PostgreSQL at {}: {error}",
                        target.display()
                    )));
                }
                Err(_) => {
                    tracing::error!(
                        activity_id = connection_id.to_string().as_str(),
                        backend = target.display().as_str(),
                        "Timed out connecting to backend PostgreSQL (TCP)"
                    );
                    return Err(DocumentDBError::internal_error(format!(
                        "Timed out connecting to backend PostgreSQL at {}",
                        target.display()
                    )));
                }
            };
            configure_backend_tcp(&stream);
            Ok(Box::new(stream))
        }
        PgBackendTarget::Unix(dir, port) => {
            let path = PgBackendTarget::unix_socket_path(dir, *port);
            let connect = timeout(
                BACKEND_CONNECT_TIMEOUT,
                UnixStream::connect(Path::new(&path)),
            )
            .await;
            let stream = match connect {
                Ok(Ok(stream)) => stream,
                Ok(Err(error)) => {
                    tracing::error!(
                        activity_id = connection_id.to_string().as_str(),
                        backend = path.as_str(),
                        "Failed to connect to backend PostgreSQL (Unix socket): {error}"
                    );
                    return Err(DocumentDBError::internal_error(format!(
                        "Failed to connect to backend PostgreSQL at {path}: {error}"
                    )));
                }
                Err(_) => {
                    tracing::error!(
                        activity_id = connection_id.to_string().as_str(),
                        backend = path.as_str(),
                        "Timed out connecting to backend PostgreSQL (Unix socket)"
                    );
                    return Err(DocumentDBError::internal_error(format!(
                        "Timed out connecting to backend PostgreSQL at {path}"
                    )));
                }
            };
            Ok(Box::new(stream))
        }
    }
}

/// Trait alias expressed via a supertrait blanket impl: any type that is both
/// an async reader and writer (and Send/Unpin) can back a passthrough session.
trait AsyncDuplex: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> AsyncDuplex for T {}

/// Relays both directions with a single, resettable idle deadline.
///
/// Any successful read in either direction pushes the deadline forward; if
/// neither side transfers a byte within `idle_timeout`, the session is closed.
/// On EOF from one side, that side's *write* half is shut down (a proper TCP
/// FIN) while the other direction is allowed to drain, giving the backend a
/// chance to send a final ErrorResponse/ReadyForQuery before teardown.
async fn relay_with_idle<A, B>(
    client: &mut A,
    backend: &mut B,
    idle_timeout: Duration,
) -> io::Result<(u64, u64)>
where
    A: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin + ?Sized,
{
    let mut uploaded = 0_u64;
    let mut downloaded = 0_u64;
    let mut client_buf = [0_u8; RELAY_BUFFER_SIZE];
    let mut backend_buf = [0_u8; RELAY_BUFFER_SIZE];
    let mut client_eof = false;
    let mut backend_eof = false;

    let idle_sleep = tokio::time::sleep(idle_timeout);
    tokio::pin!(idle_sleep);

    loop {
        if client_eof && backend_eof {
            break;
        }

        tokio::select! {
            () = &mut idle_sleep => {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "PostgreSQL passthrough idle timeout",
                ));
            }
            result = client.read(&mut client_buf), if !client_eof => {
                match result {
                    Ok(0) => {
                        client_eof = true;
                        // The client will not send more: let the backend finish
                        // writing by closing our side of the backend's read end.
                        let _ = backend.shutdown().await;
                    }
                    Ok(n) => {
                        backend.write_all(&client_buf[..n]).await?;
                        uploaded += n as u64;
                        idle_sleep.as_mut().reset(Instant::now() + idle_timeout);
                    }
                    Err(error) => return Err(error),
                }
            }
            result = backend.read(&mut backend_buf), if !backend_eof => {
                match result {
                    Ok(0) => {
                        backend_eof = true;
                        let _ = client.shutdown().await;
                    }
                    Ok(n) => {
                        client.write_all(&backend_buf[..n]).await?;
                        downloaded += n as u64;
                        idle_sleep.as_mut().reset(Instant::now() + idle_timeout);
                    }
                    Err(error) => return Err(error),
                }
            }
        }
    }

    Ok((uploaded, downloaded))
}

/// Handles a CancelRequest: send the fixed 16-byte packet to the backend and
/// close both write halves immediately. CancelRequest never receives a
/// response, so running it through the general relay would otherwise wait for
/// an idle timeout on a backend that intentionally stays quiet.
async fn relay_cancel<A, B>(client: &mut A, backend: &mut B) -> io::Result<()>
where
    A: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin + ?Sized,
{
    let mut packet = [0_u8; 16];
    client.read_exact(&mut packet).await?;
    backend.write_all(&packet).await?;
    backend.flush().await?;
    let _ = backend.shutdown().await;
    let _ = client.shutdown().await;
    Ok(())
}

/// Relays a native PostgreSQL front-end session to the backend server
/// byte-for-byte until either side closes, goes idle, or the gateway shuts
/// down.
///
/// The caller must have `peek`ed a PostgreSQL header first (see [`detect`]);
/// peek does not consume bytes, so the startup packet is forwarded intact.
///
/// `idle_timeout` of [`Duration::ZERO`] is interpreted as "use
/// [`FALLBACK_IDLE_TIMEOUT`]"; operators disable idleness via the dynamic
/// configuration, in which case callers pass a large explicit value.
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
    idle_timeout: Duration,
) -> Result<()> {
    let mut backend = connect_backend(target, connection_id).await?;
    let peer = client.peer_addr().ok();
    tracing::info!(
        activity_id = connection_id.to_string().as_str(),
        backend = target.display().as_str(),
        client = ?peer,
        "PostgreSQL passthrough session established"
    );

    let idle_timeout = if idle_timeout.is_zero() {
        FALLBACK_IDLE_TIMEOUT
    } else {
        idle_timeout
    };

    // CancelRequest is a one-shot packet: no response is ever sent by the
    // backend, so handle it with a dedicated, bounded path.
    if packet_kind(&client).await.is_some_and(PgPacket::is_cancel) {
        let result = tokio::select! {
            result = Box::pin(relay_cancel(&mut client, &mut *backend)) => result,
            () = shutdown.cancelled() => Ok(()),
        };
        match result {
            Ok(()) => {
                tracing::debug!(
                    activity_id = connection_id.to_string().as_str(),
                    "PostgreSQL CancelRequest forwarded"
                );
                return Ok(());
            }
            Err(error) => {
                if is_benign_disconnect(&error) {
                    return Ok(());
                }
                return Err(DocumentDBError::internal_error(format!(
                    "PostgreSQL CancelRequest failed: {error}"
                )));
            }
        }
    }

    // The general relay is wrapped in an idle watchdog so a stalled peer
    // cannot hold the session (and its admission permit) forever. Shutdown is
    // supervised here — once out of the relay — so we can shut down both write
    // halves cleanly without aliasing mutable borrows of the streams.
    // Box the relay future: it owns two 8 KiB bounce buffers, which would
    // otherwise inflate every caller's stack future to ~17 KiB. Heap-pinning
    // keeps `passthrough` / `serve_tcp_connection` futures small.
    let relay = tokio::select! {
        result = Box::pin(relay_with_idle(&mut client, &mut *backend, idle_timeout)) => result,
        () = shutdown.cancelled() => {
            // Graceful teardown: send FIN on both write halves so the backend
            // sees a clean end-of-session instead of an RST on drop.
            let _ = client.shutdown().await;
            let _ = backend.shutdown().await;
            tracing::debug!(
                activity_id = connection_id.to_string().as_str(),
                "PostgreSQL passthrough cancelled by gateway shutdown"
            );
            return Ok(());
        }
    };

    match relay {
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
            // A reset peer (client killed psql, backend restarted, idle
            // session) is a normal end-of-session, not a gateway fault.
            if is_benign_disconnect(&error) {
                tracing::debug!(
                    activity_id = connection_id.to_string().as_str(),
                    "PostgreSQL passthrough ended with a transport close: {error}"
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
/// `TimedOut` covers the idle-session path and is deliberately included so an
/// idle client does not produce error-level log noise.
fn is_benign_disconnect(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::UnexpectedEof
            | io::ErrorKind::TimedOut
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
        // Each code must carry its protocol-mandated exact length.
        for (code, len) in [
            (PG_CANCEL_REQUEST, 16),
            (PG_SSL_REQUEST, 8),
            (PG_GSSENC_REQUEST, 8),
        ] {
            let header = startup(code, len);
            assert_eq!(
                classify(&header),
                FrontendProtocol::PostgreSql,
                "code {code} with length {len} must be recognised as PostgreSQL"
            );
        }
    }

    #[test]
    fn rejects_malformed_lengths_for_known_codes() {
        // A PG-looking code with a length that contradicts the protocol must
        // fall back to MongoDB rather than being misrouted to the backend.
        assert_eq!(
            classify_packet(&startup(PG_SSL_REQUEST, 200)),
            None,
            "SSLRequest must be exactly 8 bytes"
        );
        assert_eq!(
            classify_packet(&startup(PG_CANCEL_REQUEST, 8)),
            None,
            "CancelRequest must be exactly 16 bytes"
        );
        assert_eq!(
            classify_packet(&startup(PG_PROTOCOL_V3, 8)),
            None,
            "StartupMessage needs at least a terminating byte"
        );
        assert_eq!(
            classify_packet(&startup(PG_PROTOCOL_V3, MAX_STARTUP_LENGTH + 1)),
            None,
            "oversized StartupMessage is not well-formed"
        );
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
    fn mongodb_header_with_pg_looking_code_is_not_misrouted() {
        // A MongoDB OP_MSG whose requestID happens to equal a PG magic code
        // (196608 = 0x00030000) must still be classified as MongoDB because
        // its little-endian messageLength cannot satisfy the exact PG length.
        let mut header = Vec::new();
        header.extend_from_slice(&60_u32.to_le_bytes()); // messageLength
        header.extend_from_slice(&PG_PROTOCOL_V3.to_le_bytes()); // requestID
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
    fn backend_target_is_always_the_pinned_unix_socket() {
        // The port is read from configuration, but the transport/directory is
        // pinned to the gateway's UDS dir regardless of any configured host.
        assert_eq!(
            PgBackendTarget::uds(9712),
            PgBackendTarget::Unix(POSTGRES_BACKEND_UDS_DIR.to_owned(), 9712)
        );
        assert_eq!(
            PgBackendTarget::uds(5432),
            PgBackendTarget::Unix(POSTGRES_BACKEND_UDS_DIR.to_owned(), 5432)
        );
        assert_eq!(
            PgBackendTarget::unix_socket_path("/tmp/", 9712),
            "/tmp/.s.PGSQL.9712"
        );
        assert_eq!(
            PgBackendTarget::uds(9712).display(),
            format!("{POSTGRES_BACKEND_UDS_DIR}/.s.PGSQL.9712")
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
        use tokio::net::TcpListener;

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
            let startup_packet = startup(PG_PROTOCOL_V3, 60);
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
                let target =
                    PgBackendTarget::Tcp(backend_addr.ip().to_string(), backend_addr.port());
                passthrough(
                    sock,
                    &target,
                    Uuid::new_v4(),
                    CancellationToken::new(),
                    Duration::from_secs(30),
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

            // Close the client side too: the relay completes only once both
            // directions observe EOF, so leaving the client open here would
            // keep the relay task alive until the idle timeout.
            front_client.shutdown().await.unwrap();
            drop(front_client);

            backend_task.await.unwrap();
            relay_task.await.unwrap();
        })
        .await
        .expect("passthrough relay test timed out");
    }

    /// A peer that connects but never sends a complete PG header is rejected
    /// by `detect` within the peek deadline — it must never be misclassified
    /// as a PG session (which would open a backend connection).
    #[tokio::test]
    async fn detect_rejects_stalled_peer() {
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            // Send an incomplete header then keep the socket open.
            stream.write_all(&[0x00, 0x00]).await.unwrap();
            tokio::time::sleep(PROTOCOL_PEEK_TIMEOUT + Duration::from_secs(1)).await;
        });

        let client = TcpStream::connect(addr).await.unwrap();
        let result = tokio::time::timeout(
            PROTOCOL_PEEK_TIMEOUT + Duration::from_secs(2),
            detect(&client, Uuid::new_v4()),
        )
        .await
        .expect("detect itself must not hang");
        assert!(
            result.is_err(),
            "an incomplete header must not be accepted as a protocol"
        );
        server.abort();
    }
}
