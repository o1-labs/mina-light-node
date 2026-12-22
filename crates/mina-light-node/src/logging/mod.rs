//! The server's logging: `env_logger`, set with `RUST_LOG`, behind a [`RedactingLogger`]
//! that writes each private peer's alias where a log line would name its peer ID.

mod redacting_logger;

pub use redacting_logger::RedactingLogger;

use mina_relay::PrivatePeers;

/// Log through `env_logger` (`RUST_LOG`, default `error`), never naming `private` peers.
pub fn init(private: &PrivatePeers) {
    let inner = env_logger::Builder::from_default_env().build();
    let max_level = inner.filter();
    let logger = RedactingLogger::new(inner, private);
    log::set_boxed_logger(Box::new(logger)).expect("the logger is set once");
    log::set_max_level(max_level);
}
