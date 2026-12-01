/*-------------------------------------------------------------------------
 * Copyright (c) Microsoft Corporation.  All rights reserved.
 *
 * documentdb_gateway_core/src/service/mod.rs
 *
 *-------------------------------------------------------------------------
 */

mod connection_loop;
mod docdb_openssl;
mod listener_config;
mod pg_passthrough;
mod tcp_listener;
mod tls;

pub(crate) use connection_loop::handle_stream;
pub use connection_loop::{process_request_message, DefaultRequestRouter, RequestRouter};
pub use listener_config::ListenerConfig;
pub use pg_passthrough::{
    classify as classify_frontend_protocol, detect as detect_frontend_protocol,
    passthrough as passthrough_postgres, FrontendProtocol, PgBackendTarget,
};
pub use tcp_listener::create_tcp_listeners;
pub use tls::{
    set_tls_state_dir_override, spawn_certificate_reload_task, CertificateBundle,
    CertificateStorePaths, TlsProvider,
};
