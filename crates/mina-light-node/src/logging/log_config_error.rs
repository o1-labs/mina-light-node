/// A logging setting the node cannot use.
#[derive(Debug, thiserror::Error)]
pub enum LogConfigError {
    #[error("{var}: {value}: expected text or json")]
    Format { var: &'static str, value: String },
}
