use std::io::{self, Write};

use env_logger::fmt::Formatter;
use log::Record;
use serde::Serialize;

/// A log line as JSON: `{"ts":…,"level":…,"target":…,"msg":…}`.
#[derive(Debug, Serialize)]
pub(crate) struct JsonLine<'a> {
    /// When it was logged, in RFC 3339 with milliseconds.
    ts: String,
    level: &'a str,
    /// The module that logged it, such as `mina_relay` or `libp2p_gossipsub::behaviour`.
    target: &'a str,
    msg: String,
}

impl<'a> JsonLine<'a> {
    fn of(record: &'a Record, ts: String) -> Self {
        Self {
            ts,
            level: record.level().as_str(),
            target: record.target(),
            msg: record.args().to_string(),
        }
    }
}

/// Writes `record` to `buf` as one JSON line: `env_logger`'s format for `json`.
pub(crate) fn write_json(buf: &mut Formatter, record: &Record) -> io::Result<()> {
    let line = JsonLine::of(record, buf.timestamp_millis().to_string());
    serde_json::to_writer(&mut *buf, &line)?;
    writeln!(buf)
}
