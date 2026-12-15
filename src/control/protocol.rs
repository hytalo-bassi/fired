//! Versioned control protocol messages.

use serde::{Deserialize, Serialize};

/// Control protocol version.
pub const CONTROL_VERSION: u32 = 1;

/// A control request envelope.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ControlRequest {
    /// Protocol version.
    pub version: u32,
    /// Client-chosen request identifier.
    pub id: u64,
    /// Method name.
    pub method: String,
    /// Method parameters.
    #[serde(default)]
    pub params: serde_json::Value,
}

/// A control response envelope.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ControlResponse {
    /// Protocol version.
    pub version: u32,
    /// Request identifier, or zero when the request could not be parsed.
    pub id: u64,
    /// Whether the request succeeded.
    pub ok: bool,
    /// Result value on success.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<serde_json::Value>,
    /// Error body on failure.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<ControlErrorBody>,
}

/// A structured protocol error.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ControlErrorBody {
    /// Stable machine-readable code.
    pub code: String,
    /// Human-readable message.
    pub message: String,
}

impl ControlResponse {
    /// Construct a success response.
    #[must_use]
    pub fn success(id: u64, result: serde_json::Value) -> Self {
        Self {
            version: CONTROL_VERSION,
            id,
            ok: true,
            result: Some(result),
            error: None,
        }
    }

    /// Construct an error response.
    #[must_use]
    pub fn failure(id: u64, code: &str, message: impl Into<String>) -> Self {
        Self {
            version: CONTROL_VERSION,
            id,
            ok: false,
            result: None,
            error: Some(ControlErrorBody {
                code: code.to_string(),
                message: message.into(),
            }),
        }
    }
}

/// One control request awaiting a runtime answer.
#[derive(Debug)]
pub struct PendingRequest {
    /// Parsed request.
    pub request: ControlRequest,
    /// Reply channel to the connection task.
    pub reply: tokio::sync::oneshot::Sender<ControlResponse>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn envelopes_round_trip_without_nulls() {
        let request = ControlRequest {
            version: CONTROL_VERSION,
            id: 4,
            method: "status".into(),
            params: serde_json::json!({}),
        };
        let encoded = serde_json::to_string(&request).expect("encode");
        let decoded: ControlRequest = serde_json::from_str(&encoded).expect("decode");
        assert_eq!(decoded.id, 4);
        assert_eq!(decoded.method, "status");
        let response = ControlResponse::success(4, serde_json::json!({"ok": true}));
        let encoded = serde_json::to_string(&response).expect("encode");
        assert!(!encoded.contains("error"));
        let decoded: ControlResponse = serde_json::from_str(&encoded).expect("decode");
        assert!(decoded.ok);
        assert_eq!(decoded.id, 4);
        let error = ControlResponse::failure(2, "invalid_request", "bad");
        let encoded = serde_json::to_string(&error).expect("encode");
        assert!(!encoded.contains("result"));
        assert!(error.error.is_some());
    }
}
