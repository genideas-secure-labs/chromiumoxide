//! JavaScript strings can contain an unpaired UTF-16 code unit. Chrome
//! escapes it in JSON, but Rust strings cannot represent it. Fail only
//! the matching command, without printing or silently changing its value.
use chromiumoxide_types::{CallId, Error, Response};
use serde::{Deserialize, de::IgnoredAny};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    id: CallId,
    #[serde(rename = "result")]
    _result: IgnoredAny,
    #[serde(rename = "sessionId")]
    _session: Option<String>,
}

pub(super) fn failure(frame: &[u8]) -> Option<Response> {
    // Called only after normal decoding failed. IgnoredAny validates the
    // JSON syntax without converting escaped code units into Rust strings.
    let text = std::str::from_utf8(frame).ok()?;
    if !text.trim_start().starts_with('{') || !text.contains("\\u") {
        return None;
    }
    let envelope: Envelope = serde_json::from_str(text).ok()?;
    // serde_json exposes only the broad Syntax category publicly. Fail
    // closed on other errors (including any new diagnostic wording).
    let err = serde_json::from_str::<serde_json::Value>(text).err()?;
    let diagnostic = err.to_string();
    if !diagnostic.starts_with("lone leading surrogate in hex escape")
        && !diagnostic.starts_with("unexpected end of hex escape")
    {
        return None;
    }
    Some(Response {
        id: envelope.id,
        result: None,
        error: Some(Error {
            code: -32000,
            message: "CDP result contains an unpaired UTF-16 surrogate".into(),
        }),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_only_the_affected_call() {
        for escape in [r"\ud800", r"\uDFff", r"\ud800\u0041"] {
            let text =
                format!(r#"{{"result":{{"value":["secret{escape}"]}},"sessionId":"s","id":42}}"#);
            let response = failure(text.as_bytes()).unwrap();
            assert_eq!(response.id, CallId::new(42));
            assert!(response.result.is_none());
            let message = response.error.unwrap().message;
            assert!(message.contains("surrogate"));
            assert!(!message.contains("secret"));
        }
    }

    #[test]
    fn preserves_normal_or_untrusted_frames() {
        for text in [
            r#"{"id":1,"result":{"value":"\uD83D\uDE00"}}"#,
            r#"{"id":1,"result":{"value":"\\uD800"}}"#,
            r#"{"id":1,"result":{"value":"\uD800"}"#,
            r#"{"id":1,"result":{"value":"\uD800\uZZZZ"}}"#,
            r#"{"id":1,"result":{},"sessionId":"\ud800"}"#,
            r#"{"id":1,"id":2,"result":{"value":"\ud800"}}"#,
            r#"{"id":1,"error":{},"result":{"value":"\ud800"}}"#,
            r#"{"method":"event","params":{"value":"\ud800"}}"#,
            r#"{"id":"1","result":{"value":"\ud800"}}"#,
            r#"[1,{"value":"\ud800"}]"#,
        ] {
            assert!(failure(text.as_bytes()).is_none(), "{text}");
        }
    }
}
