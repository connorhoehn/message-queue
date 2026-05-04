use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

/// Unique identifier for a message
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct MessageId(String);

impl MessageId {
    /// Generate a new unique message ID
    pub fn generate() -> Self {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let random_suffix: u64 = rand::random();
        MessageId(format!("{}-{}", timestamp, random_suffix))
    }

    /// Get the string representation
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<String> for MessageId {
    fn from(s: String) -> Self {
        MessageId(s)
    }
}

/// A message in the queue
#[derive(Debug, Clone, PartialEq)]
pub struct Message {
    /// Unique message identifier
    pub id: MessageId,
    /// Message body content
    pub body: String,
    /// Message attributes (key-value metadata)
    pub attributes: HashMap<String, String>,
    /// Receipt handle for this message (set when received)
    pub receipt_handle: Option<String>,
    /// Number of times this message has been received
    pub receive_count: u32,
    /// Timestamp when message was enqueued (Unix epoch seconds)
    pub enqueue_time: u64,
}

impl Message {
    /// Create a new message with the given body
    pub fn new(body: String) -> Self {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();

        Message {
            id: MessageId::generate(),
            body,
            attributes: HashMap::new(),
            receipt_handle: None,
            receive_count: 0,
            enqueue_time: now,
        }
    }

    /// Create a message with attributes
    pub fn with_attributes(body: String, attributes: HashMap<String, String>) -> Self {
        let mut msg = Self::new(body);
        msg.attributes = attributes;
        msg
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn message_id_generation() {
        let id1 = MessageId::generate();
        let id2 = MessageId::generate();
        assert_ne!(id1, id2);
    }

    #[test]
    fn message_creation() {
        let msg = Message::new("test body".to_string());
        assert_eq!(msg.body, "test body");
        assert_eq!(msg.receive_count, 0);
        assert!(msg.receipt_handle.is_none());
    }

    #[test]
    fn message_with_attributes() {
        let mut attrs = HashMap::new();
        attrs.insert("key1".to_string(), "value1".to_string());

        let msg = Message::with_attributes("test".to_string(), attrs);
        assert_eq!(msg.attributes.get("key1").unwrap(), "value1");
    }
}
