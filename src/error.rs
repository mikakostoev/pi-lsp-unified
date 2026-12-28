use std::fmt;

#[derive(Debug, Clone)]
pub struct LspError {
    pub code: &'static str,
    pub message: String,
}

impl LspError {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self { code, message: message.into() }
    }
    pub fn timeout(m: impl Into<String>) -> Self { Self::new("TIMEOUT", m) }
    pub fn crashed(m: impl Into<String>) -> Self { Self::new("CRASHED", m) }
    pub fn not_installed(m: impl Into<String>) -> Self { Self::new("NOT_INSTALLED", m) }
    pub fn not_found(m: impl Into<String>) -> Self { Self::new("NOT_FOUND", m) }
    pub fn protocol(m: impl Into<String>) -> Self { Self::new("PROTOCOL", m) }
    pub fn unsupported(m: impl Into<String>) -> Self { Self::new("UNSUPPORTED", m) }
    pub fn invalid_position(m: impl Into<String>) -> Self { Self::new("INVALID_POSITION", m) }
    pub fn untrusted(m: impl Into<String>) -> Self { Self::new("UNTRUSTED", m) }
    pub fn server_not_ready(m: impl Into<String>) -> Self { Self::new("SERVER_NOT_READY", m) }
    pub fn invalid_result_id(m: impl Into<String>) -> Self { Self::new("INVALID_RESULT_ID", m) }
    pub fn io(m: impl Into<String>) -> Self { Self::new("IO", m) }
}

impl fmt::Display for LspError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[{}] {}", self.code, self.message)
    }
}
impl std::error::Error for LspError {}

pub type LspResult<T> = Result<T, LspError>;

impl From<std::io::Error> for LspError {
    fn from(e: std::io::Error) -> Self { LspError::io(e.to_string()) }
}
impl From<serde_json::Error> for LspError {
    fn from(e: serde_json::Error) -> Self { LspError::protocol(e.to_string()) }
}
