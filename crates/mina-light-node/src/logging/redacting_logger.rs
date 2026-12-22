use log::{Log, Metadata, Record};
use mina_relay::PrivatePeers;

/// A logger that writes each private peer's alias (`private-peer-1`) where a log line
/// would name its peer ID, then passes the line on. It covers libp2p's lines too, which
/// name peers freely: a private peer's ID stays out of the logs whoever writes them.
pub struct RedactingLogger<L> {
    inner: L,
    /// Each private peer's ID, as log lines print it, and its alias.
    replacements: Vec<(String, String)>,
}

impl<L: Log> RedactingLogger<L> {
    pub fn new(inner: L, private: &PrivatePeers) -> Self {
        let replacements = private
            .aliases()
            .map(|(id, alias)| (id.to_string(), alias.to_string()))
            .collect();
        Self {
            inner,
            replacements,
        }
    }

    /// `line` with every private peer's ID replaced, or `None` if it names none.
    fn redacted(&self, line: &str) -> Option<String> {
        let mut redacted = None;
        for (id, alias) in &self.replacements {
            let current = redacted.as_deref().unwrap_or(line);
            if current.contains(id.as_str()) {
                redacted = Some(current.replace(id.as_str(), alias));
            }
        }
        redacted
    }
}

impl<L: Log> Log for RedactingLogger<L> {
    fn enabled(&self, metadata: &Metadata) -> bool {
        self.inner.enabled(metadata)
    }

    fn log(&self, record: &Record) {
        if !self.inner.enabled(record.metadata()) {
            return;
        }
        if self.replacements.is_empty() {
            return self.inner.log(record);
        }
        let line = record.args().to_string();
        match self.redacted(&line) {
            None => self.inner.log(record),
            Some(redacted) => self.inner.log(
                &Record::builder()
                    .metadata(record.metadata().clone())
                    .args(format_args!("{redacted}"))
                    .module_path(record.module_path())
                    .file(record.file())
                    .line(record.line())
                    .build(),
            ),
        }
    }

    fn flush(&self) {
        self.inner.flush()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use log::Level;
    use mina_relay::{PeerId, PrivatePeer};

    use super::*;

    /// Keeps what it is asked to log.
    #[derive(Default)]
    struct Lines(Mutex<Vec<(String, String)>>);

    impl Log for Lines {
        fn enabled(&self, metadata: &Metadata) -> bool {
            metadata.level() <= Level::Info
        }

        fn log(&self, record: &Record) {
            let line = (record.target().to_string(), record.args().to_string());
            self.0.lock().unwrap().push(line);
        }

        fn flush(&self) {}
    }

    fn private(ids: &[PeerId]) -> PrivatePeers {
        PrivatePeers::new(
            ids.iter()
                .map(|&id| PrivatePeer { id, addr: None })
                .collect(),
        )
    }

    fn log(logger: &RedactingLogger<Lines>, level: Level, target: &str, line: &str) {
        logger.log(
            &Record::builder()
                .level(level)
                .target(target)
                .args(format_args!("{line}"))
                .build(),
        );
    }

    fn lines(logger: RedactingLogger<Lines>) -> Vec<(String, String)> {
        logger.inner.0.into_inner().unwrap()
    }

    #[test]
    fn writes_the_alias_for_each_private_peer_id() {
        let [producer, second] = [PeerId::random(), PeerId::random()];
        let logger = RedactingLogger::new(Lines::default(), &private(&[producer, second]));
        let line =
            format!("GRAFT: ignoring request from direct peer {producer}; {second} and {producer}");
        log(&logger, Level::Warn, "libp2p_gossipsub::behaviour", &line);
        assert_eq!(
            lines(logger),
            [(
                "libp2p_gossipsub::behaviour".to_string(),
                "GRAFT: ignoring request from direct peer private-peer-1; private-peer-2 and private-peer-1".to_string()
            )]
        );
    }

    #[test]
    fn passes_other_lines_on_unchanged() {
        let stranger = PeerId::random();
        let logger = RedactingLogger::new(Lines::default(), &private(&[PeerId::random()]));
        log(
            &logger,
            Level::Info,
            "mina_relay",
            &format!("dialing {stranger}"),
        );
        assert_eq!(
            lines(logger),
            [("mina_relay".to_string(), format!("dialing {stranger}"))]
        );
    }

    #[test]
    fn drops_what_the_inner_logger_would_not_log() {
        let producer = PeerId::random();
        let logger = RedactingLogger::new(Lines::default(), &private(&[producer]));
        log(&logger, Level::Debug, "mina_relay", &format!("{producer}"));
        assert!(lines(logger).is_empty());
    }
}
