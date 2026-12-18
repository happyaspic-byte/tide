use std::fmt;

/// Result alias used across tide crates.
pub type Result<T> = std::result::Result<T, TideError>;

#[derive(Debug, thiserror::Error)]
pub enum TideError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("database error: {0}")]
    Db(#[from] rusqlite::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("crypto error: {0}")]
    Crypto(String),
    #[error("invalid path: {0}")]
    InvalidPath(String),
    #[error("invalid input: {0}")]
    InvalidInput(String),
    #[error("invalid invite: {0}")]
    Invite(String),
    #[error("invite expired")]
    InviteExpired,
    #[error("invite already used")]
    InviteUsed,
    #[error("invite revoked")]
    InviteRevoked,
    #[error("not found: {0}")]
    NotFound(String),
    #[error("permission denied: {0}")]
    PermissionDenied(String),
    #[error("corrupt data: {0}")]
    Corrupt(String),
    #[error("config error: {0}")]
    Config(String),
    #[error("protocol error: {0}")]
    Protocol(String),
}

impl TideError {
    pub fn crypto(msg: impl fmt::Display) -> Self {
        TideError::Crypto(msg.to_string())
    }
    pub fn input(msg: impl fmt::Display) -> Self {
        TideError::InvalidInput(msg.to_string())
    }
    pub fn protocol(msg: impl fmt::Display) -> Self {
        TideError::Protocol(msg.to_string())
    }
    pub fn corrupt(msg: impl fmt::Display) -> Self {
        TideError::Corrupt(msg.to_string())
    }
    /// Machine-readable kind for API responses.
    pub fn kind(&self) -> &'static str {
        match self {
            TideError::Io(_) => "io",
            TideError::Db(_) => "db",
            TideError::Json(_) => "json",
            TideError::Crypto(_) => "crypto",
            TideError::InvalidPath(_) => "invalid_path",
            TideError::InvalidInput(_) => "invalid_input",
            TideError::Invite(_) => "invite",
            TideError::InviteExpired => "invite_expired",
            TideError::InviteUsed => "invite_used",
            TideError::InviteRevoked => "invite_revoked",
            TideError::NotFound(_) => "not_found",
            TideError::PermissionDenied(_) => "permission_denied",
            TideError::Corrupt(_) => "corrupt",
            TideError::Config(_) => "config",
            TideError::Protocol(_) => "protocol",
        }
    }
}
