//! The server's logging: `env_logger`, set with `RUST_LOG`, as text or JSON lines, behind a
//! [`RedactingLogger`] that writes each private peer's alias where a log line would name
//! its peer ID.

mod json_line;
mod log_config;
mod log_config_error;
mod log_format;
mod redacting_logger;
#[cfg(test)]
mod tests;

pub use log_config::LogConfig;
pub use log_config_error::LogConfigError;
pub use log_format::LogFormat;
pub use redacting_logger::RedactingLogger;

use env_logger::Builder;
use json_line::write_json;
use mina_relay::PrivatePeers;

/// How log lines are written: `text`, the default, or `json`, one object per line.
pub const LOG_FORMAT_VAR: &str = "LIGHT_NODE_LOG_FORMAT";

/// Log through `env_logger` (`RUST_LOG`, default `error`) as `config` says, never naming
/// `private` peers.
pub fn init(private: &PrivatePeers, config: LogConfig) {
    let inner = formatted(Builder::from_default_env(), config.format).build();
    let max_level = inner.filter();
    let logger = RedactingLogger::new(inner, private);
    log::set_boxed_logger(Box::new(logger)).expect("the logger is set once");
    log::set_max_level(max_level);
}

/// `builder`, writing lines in `format`.
fn formatted(mut builder: Builder, format: LogFormat) -> Builder {
    if format == LogFormat::Json {
        builder.format(write_json);
    }
    builder
}
