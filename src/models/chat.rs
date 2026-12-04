//! Chat-completion request shape and validation.
//!
//! The gateway checks only the subset of the OpenAI request it relies on
//! (`model`, `messages`, `stream`). The original JSON bytes, including any extra
//! fields such as `temperature`, are forwarded to the upstream untouched.

use std::{borrow::Cow, fmt};

use serde::Deserialize;

/// How the client asked to receive the completion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ResponseMode {
    /// One JSON body, returned after the upstream finishes (`"stream"` absent or `false`).
    Buffered,
    /// Server-Sent Events, relayed as they arrive (`"stream": true`).
    Streaming,
}

/// Why a chat-completion request was rejected before reaching the upstream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct InvalidChatRequest(String);

impl fmt::Display for InvalidChatRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// The fields the gateway validates. Strings borrow from the request body when possible.
#[derive(Debug, Deserialize)]
struct ChatCompletionRequest<'a> {
    #[serde(borrow)]
    model: Cow<'a, str>,
    #[serde(borrow)]
    messages: Vec<ChatMessage<'a>>,
    stream: Option<bool>,
}

#[derive(Debug, Deserialize)]
struct ChatMessage<'a> {
    #[serde(borrow)]
    role: Cow<'a, str>,
    #[serde(borrow)]
    #[expect(
        dead_code,
        reason = "deserialized only to require a string `content`; the original bytes are forwarded"
    )]
    content: Cow<'a, str>,
}

/// Parses and validates a raw chat-completion body.
///
/// Returns how the client wants the response delivered.
pub(crate) fn validate_chat_request(body: &[u8]) -> Result<ResponseMode, InvalidChatRequest> {
    let request: ChatCompletionRequest<'_> = serde_json::from_slice(body)
        .map_err(|err| InvalidChatRequest(format!("invalid request JSON: {err}")))?;

    request.validate()?;
    Ok(request.response_mode())
}

impl ChatCompletionRequest<'_> {
    fn validate(&self) -> Result<(), InvalidChatRequest> {
        if self.model.trim().is_empty() {
            return Err(invalid("field `model` must not be empty"));
        }

        if self.messages.is_empty() {
            return Err(invalid(
                "field `messages` must contain at least one message",
            ));
        }

        if self.messages.iter().any(|msg| msg.role.trim().is_empty()) {
            return Err(invalid("each message must include a non-empty `role`"));
        }

        Ok(())
    }

    fn response_mode(&self) -> ResponseMode {
        if self.stream == Some(true) {
            ResponseMode::Streaming
        } else {
            ResponseMode::Buffered
        }
    }
}

fn invalid(message: &str) -> InvalidChatRequest {
    InvalidChatRequest(message.to_owned())
}
