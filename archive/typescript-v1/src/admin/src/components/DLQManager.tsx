import { useState, useEffect } from 'react';
import { fetchQueues, fetchQueueInspection, fetchMessages, redriveMessages } from '../api';
import type { Message } from '../types';
import './DLQManager.css';

interface DLQInfo {
  name: string;
  messageCount: number;
  messages: Message[];
}

export default function DLQManager() {
  const [dlqs, setDlqs] = useState<DLQInfo[]>([]);
  const [selectedDlq, setSelectedDlq] = useState<string | null>(null);
  const [targetQueue, setTargetQueue] = useState('');
  const [maxMessages, setMaxMessages] = useState('100');
  const [redriving, setRedriving] = useState(false);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [success, setSuccess] = useState<string | null>(null);

  const loadDLQs = async () => {
    try {
      const { queues } = await fetchQueues();
      const dlqQueues = queues.filter((q) => q.includes('dlq') || q.includes('DLQ'));

      const dlqData = await Promise.all(
        dlqQueues.map(async (name) => {
          try {
            const inspection = await fetchQueueInspection(name);
            const messagesRes = await fetchMessages(name, 5);

            return {
              name,
              messageCount: inspection.total_messages,
              messages: messagesRes.messages,
            };
          } catch (err) {
            console.error(`Failed to load DLQ ${name}:`, err);
            return {
              name,
              messageCount: 0,
              messages: [],
            };
          }
        })
      );

      setDlqs(dlqData);
      setError(null);
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to load DLQs');
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    loadDLQs();
    const interval = setInterval(loadDLQs, 5000);
    return () => clearInterval(interval);
  }, []);

  const handleRedrive = async () => {
    if (!selectedDlq || !targetQueue) {
      setError('Please select a DLQ and target queue');
      return;
    }

    setRedriving(true);
    setError(null);
    setSuccess(null);

    try {
      const result = await redriveMessages(selectedDlq, targetQueue, parseInt(maxMessages, 10));
      setSuccess(`Successfully redriven ${result.messages_redriven} messages to ${targetQueue}`);
      await loadDLQs();
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to redrive messages');
    } finally {
      setRedriving(false);
    }
  };

  if (loading) {
    return <div className="loading">Loading DLQ data...</div>;
  }

  return (
    <div className="dlq-manager">
      <h1>Dead Letter Queue Management</h1>

      {error && <div className="alert alert-error">{error}</div>}
      {success && <div className="alert alert-success">{success}</div>}

      {dlqs.length === 0 ? (
        <p className="no-dlqs">No DLQ queues found</p>
      ) : (
        <div className="dlq-content">
          <div className="dlq-list">
            <h2>DLQ Queues</h2>
            <table className="dlq-table">
              <thead>
                <tr>
                  <th>Queue Name</th>
                  <th>Message Count</th>
                  <th>Action</th>
                </tr>
              </thead>
              <tbody>
                {dlqs.map((dlq) => (
                  <tr
                    key={dlq.name}
                    className={selectedDlq === dlq.name ? 'selected' : ''}
                  >
                    <td>{dlq.name}</td>
                    <td>{dlq.messageCount}</td>
                    <td>
                      <button
                        onClick={() => setSelectedDlq(dlq.name)}
                        className="btn-select"
                      >
                        Select
                      </button>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>

          {selectedDlq && (
            <div className="dlq-details">
              <h2>Redrive Configuration</h2>
              <div className="redrive-form">
                <div className="form-group">
                  <label>Source DLQ</label>
                  <input type="text" value={selectedDlq} disabled />
                </div>
                <div className="form-group">
                  <label>Target Queue</label>
                  <input
                    type="text"
                    value={targetQueue}
                    onChange={(e) => setTargetQueue(e.target.value)}
                    placeholder="Enter target queue name"
                  />
                </div>
                <div className="form-group">
                  <label>Max Messages</label>
                  <input
                    type="number"
                    value={maxMessages}
                    onChange={(e) => setMaxMessages(e.target.value)}
                    min="1"
                    max="1000"
                  />
                </div>
                <button
                  onClick={handleRedrive}
                  disabled={redriving || !targetQueue}
                  className="btn-redrive"
                >
                  {redriving ? 'Redriving...' : 'Start Redrive'}
                </button>
              </div>

              <div className="dlq-messages">
                <h3>Sample Messages ({dlqs.find((d) => d.name === selectedDlq)?.messages.length ?? 0})</h3>
                {dlqs.find((d) => d.name === selectedDlq)?.messages.map((message) => (
                  <div key={message.receipt_handle} className="message-preview">
                    <div className="message-preview-id">{message.message_id}</div>
                    <div className="message-preview-body">
                      {message.body.length > 200
                        ? message.body.slice(0, 200) + '...'
                        : message.body}
                    </div>
                    <div className="message-preview-meta">
                      Receive count: {message.approximate_receive_count}
                    </div>
                  </div>
                ))}
              </div>
            </div>
          )}
        </div>
      )}
    </div>
  );
}
