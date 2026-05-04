import { useState, useEffect } from 'react';
import { useParams } from 'react-router-dom';
import { fetchMessages, deleteMessage } from '../api';
import type { Message } from '../types';
import './MessageBrowser.css';

export default function MessageBrowser() {
  const { queueName } = useParams<{ queueName: string }>();
  const [messages, setMessages] = useState<Message[]>([]);
  const [expandedId, setExpandedId] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const loadMessages = async () => {
    if (!queueName) return;

    setLoading(true);
    try {
      const res = await fetchMessages(queueName, 10);
      setMessages(res.messages);
      setError(null);
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to load messages');
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    loadMessages();
  }, [queueName]);

  const handleDelete = async (receiptHandle: string, messageId: string) => {
    if (!queueName) return;
    if (!confirm(`Delete message ${messageId}?`)) return;

    try {
      await deleteMessage(queueName, receiptHandle);
      setMessages((prev) => prev.filter((m) => m.receipt_handle !== receiptHandle));
      setError(null);
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to delete message');
    }
  };

  const toggleExpand = (messageId: string) => {
    setExpandedId((prev) => (prev === messageId ? null : messageId));
  };

  if (loading && messages.length === 0) {
    return <div className="loading">Loading messages...</div>;
  }

  if (error) {
    return (
      <div className="message-browser">
        <div className="error">Error: {error}</div>
        <button onClick={loadMessages} className="btn-reload">
          Retry
        </button>
      </div>
    );
  }

  return (
    <div className="message-browser">
      <div className="message-browser-header">
        <h2>Messages</h2>
        <button onClick={loadMessages} className="btn-reload" disabled={loading}>
          {loading ? 'Loading...' : 'Peek Messages'}
        </button>
      </div>

      {messages.length === 0 ? (
        <p className="no-messages">No messages available</p>
      ) : (
        <div className="message-list">
          {messages.map((message) => {
            const isExpanded = expandedId === message.message_id;
            const bodyPreview =
              message.body.length > 100 ? message.body.slice(0, 100) + '...' : message.body;

            return (
              <div key={message.receipt_handle} className="message-card">
                <div className="message-header" onClick={() => toggleExpand(message.message_id)}>
                  <div className="message-id">{message.message_id}</div>
                  <div className="message-meta">
                    <span className="receive-count">
                      Receives: {message.approximate_receive_count}
                    </span>
                    <span className="timestamp">
                      {new Date(message.sent_timestamp).toLocaleString()}
                    </span>
                  </div>
                </div>

                {!isExpanded && <div className="message-body-preview">{bodyPreview}</div>}

                {isExpanded && (
                  <div className="message-details">
                    <div className="detail-section">
                      <h4>Body</h4>
                      <pre className="message-body-full">{message.body}</pre>
                    </div>

                    {Object.keys(message.attributes).length > 0 && (
                      <div className="detail-section">
                        <h4>Attributes</h4>
                        <div className="attributes-grid">
                          {Object.entries(message.attributes).map(([key, value]) => (
                            <div key={key} className="attribute-item">
                              <div className="attribute-key">{key}</div>
                              <div className="attribute-value">{value}</div>
                            </div>
                          ))}
                        </div>
                      </div>
                    )}

                    <div className="detail-section">
                      <h4>Metadata</h4>
                      <div className="metadata-grid">
                        <div>
                          <strong>MD5:</strong> {message.md5_of_body}
                        </div>
                        <div>
                          <strong>Receipt Handle:</strong> {message.receipt_handle}
                        </div>
                        {message.message_group_id && (
                          <div>
                            <strong>Group ID:</strong> {message.message_group_id}
                          </div>
                        )}
                      </div>
                    </div>

                    <button
                      onClick={() => handleDelete(message.receipt_handle, message.message_id)}
                      className="btn-delete"
                    >
                      Delete Message
                    </button>
                  </div>
                )}
              </div>
            );
          })}
        </div>
      )}
    </div>
  );
}
