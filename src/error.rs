//! Error types for media source operations.
//!
//! This module defines the error types that can occur when interacting with
//! media players across different platforms.

use std::result;

#[cfg(target_os = "linux")]
use zbus::{fdo, zvariant};

use thiserror::Error;

/// Errors that can occur when using the media source.
///
/// This enum is marked `#[non_exhaustive]`, so new variants may be added in a
/// future minor release without a breaking change. Match with a wildcard arm
/// (`_ => ...`) to remain forward compatible.
#[derive(Clone, Error, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum MediaSourceError {
    /// The requested player was not found or is not currently running.
    #[error("Player not found: {0}")]
    PlayerNotFound(String),

    /// The host application is not authorized to control the media player.
    ///
    /// On macOS this is reported when the Automation (Apple Events) permission
    /// has not been granted to the host application. The user must grant it in
    /// System Settings → Privacy & Security → Automation.
    #[error("Permission denied: {0}")]
    PermissionDenied(String),

    /// Failed to connect to the underlying media service.
    #[error("Failed to connect to media service: {0}")]
    ConnectionError(String),

    /// Failed to parse media information from the system.
    #[error("Failed to parse media information: {0}")]
    ParseError(String),

    /// The current platform is not supported.
    #[error("Platform not supported")]
    UnsupportedPlatform,

    /// An internal error occurred.
    #[error("Internal error: {0}")]
    InternalError(String),
}

#[cfg(target_os = "linux")]
impl From<zbus::Error> for MediaSourceError {
    fn from(value: zbus::Error) -> Self {
        Self::ConnectionError(value.to_string())
    }
}

#[cfg(target_os = "linux")]
impl From<zvariant::Error> for MediaSourceError {
    fn from(value: zvariant::Error) -> Self {
        Self::ParseError(value.to_string())
    }
}

#[cfg(target_os = "linux")]
impl From<fdo::Error> for MediaSourceError {
    fn from(value: fdo::Error) -> Self {
        match value {
            // Not an error reply from the bus but a failure of the call itself, such as a lost
            // connection.
            fdo::Error::ZBus(e) => e.into(),
            e => Self::ParseError(e.to_string()),
        }
    }
}

#[cfg(target_os = "macos")]
impl From<serde_json::Error> for MediaSourceError {
    fn from(value: serde_json::Error) -> Self {
        Self::ParseError(value.to_string())
    }
}

/// Result type alias for media source operations.
///
/// This is a convenience type alias that uses [`MediaSourceError`] as the error type.
/// Most functions in this crate return this type.
///
/// # Examples
///
/// ```
/// use nowhear::Result;
///
/// fn example_function() -> Result<String> {
///     Ok("success".to_string())
/// }
/// ```
pub type Result<T> = result::Result<T, MediaSourceError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_player_not_found_display() {
        let err = MediaSourceError::PlayerNotFound("spotify".to_string());
        assert_eq!(err.to_string(), "Player not found: spotify");
    }

    #[test]
    fn test_permission_denied_display() {
        let err = MediaSourceError::PermissionDenied("not authorized".to_string());
        assert_eq!(err.to_string(), "Permission denied: not authorized");
    }

    #[test]
    fn test_connection_error_display() {
        let err = MediaSourceError::ConnectionError("timeout".to_string());
        assert_eq!(
            err.to_string(),
            "Failed to connect to media service: timeout"
        );
    }

    #[test]
    fn test_parse_error_display() {
        let err = MediaSourceError::ParseError("invalid JSON".to_string());
        assert_eq!(
            err.to_string(),
            "Failed to parse media information: invalid JSON"
        );
    }

    #[test]
    fn test_unsupported_platform_display() {
        let err = MediaSourceError::UnsupportedPlatform;
        assert_eq!(err.to_string(), "Platform not supported");
    }

    #[test]
    fn test_internal_error_display() {
        let err = MediaSourceError::InternalError("unexpected state".to_string());
        assert_eq!(err.to_string(), "Internal error: unexpected state");
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn test_from_serde_json_error() {
        let json_err = serde_json::from_str::<serde_json::Value>("{invalid}")
            .expect_err("input is intentionally malformed JSON");
        let err = MediaSourceError::from(json_err);
        assert!(matches!(err, MediaSourceError::ParseError(_)));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_from_zbus_error() {
        let zbus_err = zbus::Error::Failure("something failed".to_string());
        let err = MediaSourceError::from(zbus_err);
        assert!(matches!(err, MediaSourceError::ConnectionError(_)));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_from_zbus_zvariant_error() {
        let variant_err = zvariant::Error::Message("invalid type".to_string());
        let err = MediaSourceError::from(variant_err);
        assert!(matches!(err, MediaSourceError::ParseError(_)));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_from_zbus_fdo_error() {
        let fdo_err = fdo::Error::Failed("fdo failure".to_string());
        let err = MediaSourceError::from(fdo_err);
        assert!(matches!(err, MediaSourceError::ParseError(_)));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_from_zbus_fdo_error_wrapping_zbus_error() {
        let fdo_err = fdo::Error::ZBus(zbus::Error::Failure("something failed".to_string()));
        let err = MediaSourceError::from(fdo_err);
        assert!(matches!(err, MediaSourceError::ConnectionError(_)));
    }
}
