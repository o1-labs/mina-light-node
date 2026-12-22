use std::io::{self, Write};
use std::sync::{Arc, Mutex};

use env_logger::Target;
use log::{Level, LevelFilter, Log, Record};
use mina_relay::{PeerId, PrivatePeer};

use super::*;

/// A pipe for `env_logger` that keeps what it is given.
#[derive(Clone, Default)]
struct Written(Arc<Mutex<Vec<u8>>>);

impl Write for Written {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// What the server's logger writes for one line, in `format`, never naming `private`.
fn written(format: LogFormat, private: &[PeerId], target: &str, line: &str) -> String {
    let pipe = Written::default();
    let mut builder = Builder::new();
    builder
        .filter_level(LevelFilter::Info)
        .target(Target::Pipe(Box::new(pipe.clone())));
    let inner = formatted(builder, format).build();
    let private = PrivatePeers::new(
        private
            .iter()
            .map(|&id| PrivatePeer { id, addr: None })
            .collect(),
    );
    let logger = RedactingLogger::new(inner, &private);
    logger.log(
        &Record::builder()
            .level(Level::Warn)
            .target(target)
            .args(format_args!("{line}"))
            .build(),
    );
    logger.flush();
    let bytes = pipe.0.lock().unwrap().clone();
    String::from_utf8(bytes).unwrap()
}

#[test]
fn writes_one_json_object_per_line() {
    let text = written(LogFormat::Json, &[], "mina_relay", "a \"quoted\"\nline");
    assert_eq!(text.lines().count(), 1, "{text}");
    let line: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(line["level"], "WARN");
    assert_eq!(line["target"], "mina_relay");
    assert_eq!(line["msg"], "a \"quoted\"\nline");
    let ts = line["ts"].as_str().unwrap();
    assert!(ts.ends_with('Z') && ts.contains('T'), "{ts}");
}

#[test]
fn a_json_line_names_no_private_peer() {
    let producer = PeerId::random();
    let line = format!("GRAFT: ignoring request from direct peer {producer}");
    let text = written(
        LogFormat::Json,
        &[producer],
        "libp2p_gossipsub::behaviour",
        &line,
    );
    let line: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(
        line["msg"],
        "GRAFT: ignoring request from direct peer private-peer-1"
    );
}

#[test]
fn text_stays_env_loggers_own() {
    let text = written(LogFormat::Text, &[], "mina_relay", "peers connected: 3");
    assert!(text.contains("WARN"), "{text}");
    assert!(text.contains("mina_relay"), "{text}");
    assert!(text.trim_end().ends_with("peers connected: 3"), "{text}");
    assert!(serde_json::from_str::<serde_json::Value>(&text).is_err());
}
