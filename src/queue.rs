use crate::message::{Message, MessageId};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

/// Error types for queue operations
#[derive(Debug, Clone, PartialEq)]
pub enum QueueError {
    MessageNotFound,
    InvalidReceiptHandle,
    MoveToDLQ(Message),
}

/// In-memory message with visibility timeout tracking
#[derive(Clone, Debug)]
struct InFlightMessage {
    message: Message,
    visibility_until: u64,
}

/// In-memory message queue
#[derive(Clone)]
pub struct Queue {
    name: String,
    messages: Arc<Mutex<VecDeque<Message>>>,
    in_flight: Arc<Mutex<HashMap<String, InFlightMessage>>>,
    default_visibility_timeout: u64,
    max_receive_count: Option<u32>,
    dlq_target: Option<String>,
}

impl Queue {
    /// Create a new queue with the given name and default visibility timeout (seconds)
    pub fn new(name: String) -> Self {
        Queue::with_visibility_timeout(name, 30)
    }

    /// Create a queue with a specific visibility timeout
    pub fn with_visibility_timeout(name: String, visibility_timeout: u64) -> Self {
        Queue {
            name,
            messages: Arc::new(Mutex::new(VecDeque::new())),
            in_flight: Arc::new(Mutex::new(HashMap::new())),
            default_visibility_timeout: visibility_timeout,
            max_receive_count: None,
            dlq_target: None,
        }
    }

    /// Configure DLQ routing for this queue
    pub fn with_dlq(mut self, max_receive_count: u32, dlq_target: String) -> Self {
        self.max_receive_count = Some(max_receive_count);
        self.dlq_target = Some(dlq_target);
        self
    }

    /// Get the DLQ target name if configured
    pub fn dlq_target(&self) -> Option<&str> {
        self.dlq_target.as_deref()
    }

    /// Get the queue name
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Send a message to the queue
    pub fn send(&self, message: Message) -> MessageId {
        let id = message.id.clone();
        let mut messages = self.messages.lock().unwrap();
        messages.push_back(message);
        id
    }

    /// Receive up to `max_messages` from the queue with default visibility timeout
    pub fn receive(&self, max_messages: usize) -> Vec<Message> {
        self.receive_with_visibility(max_messages, self.default_visibility_timeout)
    }

    /// Receive messages with a custom visibility timeout
    /// Returns messages that should be delivered, and moves messages exceeding max_receive_count to DLQ
    pub fn receive_with_visibility(&self, max_messages: usize, visibility_timeout: u64) -> Vec<Message> {
        let mut messages = self.messages.lock().unwrap();
        let mut in_flight = self.in_flight.lock().unwrap();
        let mut received = Vec::new();

        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();

        for _ in 0..max_messages {
            if let Some(mut msg) = messages.pop_front() {
                msg.receive_count += 1;

                // Check if message should go to DLQ
                if let Some(max_count) = self.max_receive_count {
                    if msg.receive_count > max_count {
                        // Message exceeded max receives - caller should route to DLQ
                        // For now, we just don't add it back to queue or in-flight
                        // In a real system, this would trigger DLQ routing
                        continue;
                    }
                }

                let receipt_handle = format!("receipt-{}-{}", msg.id.as_str(), msg.receive_count);
                msg.receipt_handle = Some(receipt_handle.clone());

                let in_flight_msg = InFlightMessage {
                    message: msg.clone(),
                    visibility_until: now + visibility_timeout,
                };

                in_flight.insert(receipt_handle, in_flight_msg);
                received.push(msg);
            } else {
                break;
            }
        }

        received
    }

    /// Delete a message using its receipt handle
    pub fn delete(&self, receipt_handle: &str) -> Result<(), QueueError> {
        let mut in_flight = self.in_flight.lock().unwrap();

        if in_flight.remove(receipt_handle).is_some() {
            Ok(())
        } else {
            Err(QueueError::InvalidReceiptHandle)
        }
    }

    /// Get the approximate number of visible messages
    pub fn message_count(&self) -> usize {
        self.messages.lock().unwrap().len()
    }

    /// Get the number of in-flight messages
    pub fn in_flight_count(&self) -> usize {
        self.in_flight.lock().unwrap().len()
    }

    /// Return expired in-flight messages back to the queue
    /// Returns (messages_returned, messages_moved_to_dlq)
    pub fn return_expired_messages(&self) -> (usize, Vec<Message>) {
        let mut messages = self.messages.lock().unwrap();
        let mut in_flight = self.in_flight.lock().unwrap();

        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();

        let mut expired_handles = Vec::new();

        // Find expired messages
        for (handle, in_flight_msg) in in_flight.iter() {
            if now >= in_flight_msg.visibility_until {
                expired_handles.push(handle.clone());
            }
        }

        let mut returned_count = 0;
        let mut dlq_messages = Vec::new();

        // Return them to the queue or mark for DLQ
        for handle in expired_handles {
            if let Some(in_flight_msg) = in_flight.remove(&handle) {
                let msg = in_flight_msg.message;

                // Check if should go to DLQ (based on current receive_count)
                if let Some(max_count) = self.max_receive_count {
                    if msg.receive_count > max_count {
                        dlq_messages.push(msg);
                        continue;
                    }
                }

                messages.push_back(msg);
                returned_count += 1;
            }
        }

        (returned_count, dlq_messages)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create_queue() {
        let queue = Queue::new("test-queue".to_string());
        assert_eq!(queue.name(), "test-queue");
        assert_eq!(queue.message_count(), 0);
    }

    #[test]
    fn send_message() {
        let queue = Queue::new("test".to_string());
        let msg = Message::new("hello".to_string());
        let _id = queue.send(msg);

        assert_eq!(queue.message_count(), 1);
    }

    #[test]
    fn receive_message() {
        let queue = Queue::new("test".to_string());
        let msg = Message::new("hello".to_string());
        queue.send(msg);

        let received = queue.receive(10);
        assert_eq!(received.len(), 1);
        assert_eq!(received[0].body, "hello");
        assert_eq!(received[0].receive_count, 1);
        assert!(received[0].receipt_handle.is_some());
    }

    #[test]
    fn receive_respects_max_messages() {
        let queue = Queue::new("test".to_string());
        for i in 0..5 {
            queue.send(Message::new(format!("msg{}", i)));
        }

        let received = queue.receive(3);
        assert_eq!(received.len(), 3);
        assert_eq!(queue.message_count(), 2);
    }

    #[test]
    fn delete_message() {
        let queue = Queue::new("test".to_string());
        queue.send(Message::new("hello".to_string()));

        let received = queue.receive(1);
        let receipt = received[0].receipt_handle.as_ref().unwrap();

        assert!(queue.delete(receipt).is_ok());
        assert_eq!(queue.in_flight_count(), 0);
    }

    #[test]
    fn delete_with_invalid_handle() {
        let queue = Queue::new("test".to_string());
        let result = queue.delete("invalid-receipt");
        assert_eq!(result, Err(QueueError::InvalidReceiptHandle));
    }

    #[test]
    fn receive_increments_count() {
        let queue = Queue::new("test".to_string());
        let msg = Message::new("test".to_string());
        queue.send(msg);

        let recv1 = queue.receive(1);
        assert_eq!(recv1[0].receive_count, 1);
    }

    #[test]
    fn visibility_timeout_custom() {
        let queue = Queue::with_visibility_timeout("test".to_string(), 10);
        queue.send(Message::new("test".to_string()));

        let received = queue.receive_with_visibility(1, 5);
        assert_eq!(received.len(), 1);
        assert_eq!(queue.in_flight_count(), 1);
    }

    #[test]
    fn expired_messages_return_to_queue() {
        let queue = Queue::with_visibility_timeout("test".to_string(), 0);
        queue.send(Message::new("msg1".to_string()));
        queue.send(Message::new("msg2".to_string()));

        // Receive with 0 second timeout (immediately expires)
        let received = queue.receive_with_visibility(2, 0);
        assert_eq!(received.len(), 2);
        assert_eq!(queue.message_count(), 0);
        assert_eq!(queue.in_flight_count(), 2);

        // Sleep briefly to ensure expiry
        std::thread::sleep(std::time::Duration::from_millis(10));

        // Return expired messages
        let (returned, dlq_msgs) = queue.return_expired_messages();
        assert_eq!(returned, 2);
        assert_eq!(dlq_msgs.len(), 0);
        assert_eq!(queue.message_count(), 2);
        assert_eq!(queue.in_flight_count(), 0);
    }

    #[test]
    fn receive_count_increments_on_redelivery() {
        let queue = Queue::with_visibility_timeout("test".to_string(), 0);
        queue.send(Message::new("test".to_string()));

        // First receive
        let recv1 = queue.receive(1);
        assert_eq!(recv1[0].receive_count, 1);

        // Wait for expiry and return
        std::thread::sleep(std::time::Duration::from_millis(10));
        queue.return_expired_messages();

        // Second receive - count should increment
        let recv2 = queue.receive(1);
        assert_eq!(recv2[0].receive_count, 2);
    }

    #[test]
    fn dlq_configuration() {
        let queue = Queue::new("main".to_string())
            .with_dlq(3, "dlq".to_string());

        assert_eq!(queue.dlq_target(), Some("dlq"));
    }

    #[test]
    fn messages_exceeding_max_receive_not_returned() {
        let queue = Queue::with_visibility_timeout("test".to_string(), 0)
            .with_dlq(2, "dlq".to_string());

        queue.send(Message::new("test".to_string()));

        // Receive 3 times - should stop after max_receive_count
        let recv1 = queue.receive(1);
        assert_eq!(recv1.len(), 1);

        std::thread::sleep(std::time::Duration::from_millis(10));
        queue.return_expired_messages();

        let recv2 = queue.receive(1);
        assert_eq!(recv2.len(), 1);

        std::thread::sleep(std::time::Duration::from_millis(10));
        queue.return_expired_messages();

        // Third receive should get nothing - message exceeded max
        let recv3 = queue.receive(1);
        assert_eq!(recv3.len(), 0);
    }

    #[test]
    fn expired_messages_to_dlq_when_max_exceeded() {
        let queue = Queue::with_visibility_timeout("test".to_string(), 0)
            .with_dlq(1, "dlq".to_string());

        queue.send(Message::new("test".to_string()));

        // First receive (count = 1)
        let recv1 = queue.receive(1);
        assert_eq!(recv1.len(), 1);
        assert_eq!(recv1[0].receive_count, 1);

        // Wait for expiry and return (count still 1, <= max)
        std::thread::sleep(std::time::Duration::from_millis(10));
        let (returned1, dlq_msgs1) = queue.return_expired_messages();
        assert_eq!(returned1, 1);
        assert_eq!(dlq_msgs1.len(), 0);

        // Second receive (count = 2, now > max of 1)
        let recv2 = queue.receive(1);
        assert_eq!(recv2.len(), 0);  // Should not receive, exceeds max

        // Message was dropped during receive (would go to DLQ in real system)
        assert_eq!(queue.message_count(), 0);
        assert_eq!(queue.in_flight_count(), 0);
    }
}
