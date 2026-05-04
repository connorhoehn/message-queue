import { useState, useEffect } from 'react';
import { useParams } from 'react-router-dom';
import { fetchMessages, deleteMessage, searchMessages } from '../api';
import type { Message } from '../types';
import './MessageBrowser.css';

export default function MessageBrowser() {
  const { queueName } = useParams<{ queueName: string }>();
  const [messages, setMessages] = useState<Message[]>([]);
  const [expandedId, setExpandedId] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [searchTerm, setSearchTerm] = useState('');
  const [searchInput, setSearchInput] = useState('');
  const [attributeFilter, setAttributeFilter] = useState('');
  const [total, setTotal] = useState(0);
  const [offset, setOffset] = useState(0);
  const limit = 20;

  const loadMessages = async () => {
    if (!queueName) return;

    setLoading(true);
    try {
      if (searchTerm || attributeFilter) {
        const res = await searchMessages(queueName, searchTerm, attributeFilter, limit, offset);
        setMessages(res.messages);
        setTotal(res.total);
      } else {
        const res = await fetchMessages(queueName, 10);
        setMessages(res.messages);
        setTotal(res.messages.length);
      }
      setError(null);
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to load messages');
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    loadMessages();
  }, [queueName, searchTerm, attributeFilter, offset]);

  // Debounced search
  useEffect(() => {
    const timer = setTimeout(() => {
      if (searchInput !== searchTerm) {
        setSearchTerm(searchInput);
        setOffset(0); // Reset to first page on new search
      }
    }, 300);
    return () => clearTimeout(timer);
  }, [searchInput]);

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

  const handleNextPage = () => {
    if (offset + limit < total) {
      setOffset(offset + limit);
    }
  };

  const handlePrevPage = () => {
    if (offset > 0) {
      setOffset(Math.max(0, offset - limit));
    }
  };

  return (
    <div className="message-browser">
      <div className="message-browser-header">
        <h2>Messages</h2>
        <button onClick={loadMessages} className="btn-reload" disabled={loading}>
          {loading ? 'Loading...' : 'Peek Messages'}
        </button>
      </div>

      <div className="search-controls">
        <input
          type="text"
          className="search-input"
          placeholder="Search by message ID or body content..."
          value={searchInput}
          onChange={(e) => setSearchInput(e.target.value)}
        />
        <input
          type="text"
          className="search-input attribute-filter"
          placeholder="Filter by attribute (e.g., status=pending)"
          value={attributeFilter}
          onChange={(e) => {
            setAttributeFilter(e.target.value);
            setOffset(0);
          }}
        />
      </div>

      {searchTerm || attributeFilter ? (
        <div className="search-results-info">
          Showing {messages.length} of {total} results
          {offset > 0 || offset + messages.length < total ? (
            <div className="pagination">
              <button onClick={handlePrevPage} disabled={offset === 0}>
                Previous
              </button>
              <span>
                {offset + 1} - {Math.min(offset + limit, total)} of {total}
              </span>
              <button onClick={handleNextPage} disabled={offset + limit >= total}>
                Next
              </button>
            </div>
          ) : null}
        </div>
      ) : null}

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
