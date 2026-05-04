import { useState, useEffect } from 'react';
import { useParams, useNavigate } from 'react-router-dom';
import { fetchQueueAttributes, fetchQueueInspection, purgeQueue, deleteQueue } from '../api';
import type { QueueAttributes, QueueInspection } from '../types';
import MessageBrowser from './MessageBrowser';
import './QueueDetail.css';

export default function QueueDetail() {
  const { queueName } = useParams<{ queueName: string }>();
  const navigate = useNavigate();
  const [attributes, setAttributes] = useState<QueueAttributes | null>(null);
  const [inspection, setInspection] = useState<QueueInspection | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const loadQueueData = async () => {
    if (!queueName) return;

    try {
      const [attrsRes, inspectionRes] = await Promise.all([
        fetchQueueAttributes(queueName),
        fetchQueueInspection(queueName),
      ]);

      setAttributes(attrsRes.attributes);
      setInspection(inspectionRes);
      setError(null);
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to load queue data');
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    loadQueueData();
    const interval = setInterval(loadQueueData, 2000);
    return () => clearInterval(interval);
  }, [queueName]);

  const handlePurge = async () => {
    if (!queueName) return;
    if (!confirm(`Purge all messages from "${queueName}"? This cannot be undone.`)) return;

    try {
      await purgeQueue(queueName);
      await loadQueueData();
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to purge queue');
    }
  };

  const handleDelete = async () => {
    if (!queueName) return;
    if (!confirm(`Delete queue "${queueName}"? This cannot be undone.`)) return;

    try {
      await deleteQueue(queueName);
      navigate('/queues');
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to delete queue');
    }
  };

  if (loading) {
    return <div className="loading">Loading queue details...</div>;
  }

  if (error) {
    return <div className="error">Error: {error}</div>;
  }

  if (!attributes || !inspection) {
    return <div className="error">Queue not found</div>;
  }

  const queueType = queueName?.endsWith('.fifo') ? 'FIFO' : 'Standard';

  return (
    <div className="queue-detail">
      <div className="queue-detail-header">
        <div>
          <h1>{queueName}</h1>
          <span className={`type-badge ${queueType.toLowerCase()}`}>{queueType}</span>
        </div>
        <div className="actions">
          <button onClick={handlePurge} className="btn btn-warning">
            Purge
          </button>
          <button onClick={handleDelete} className="btn btn-danger">
            Delete
          </button>
        </div>
      </div>

      <div className="stats-grid">
        <div className="stat-card">
          <div className="stat-label">Messages Available</div>
          <div className="stat-value">{inspection.total_messages}</div>
        </div>
        <div className="stat-card">
          <div className="stat-label">Messages In Flight</div>
          <div className="stat-value">{inspection.in_flight_messages}</div>
        </div>
        <div className="stat-card">
          <div className="stat-label">Stuck Messages</div>
          <div className="stat-value">{inspection.stuck_messages}</div>
        </div>
        <div className="stat-card">
          <div className="stat-label">Oldest Message Age</div>
          <div className="stat-value">
            {inspection.oldest_message_age_seconds !== null
              ? `${inspection.oldest_message_age_seconds}s`
              : '-'}
          </div>
        </div>
        <div className="stat-card">
          <div className="stat-label">Status</div>
          <div className="stat-value">
            <span className={`status-badge ${inspection.paused ? 'paused' : 'active'}`}>
              {inspection.paused ? 'Paused' : 'Active'}
            </span>
          </div>
        </div>
      </div>

      <div className="config-section">
        <h2>Configuration</h2>
        <div className="config-grid">
          <div className="config-item">
            <div className="config-label">Visibility Timeout</div>
            <div className="config-value">{attributes.VisibilityTimeout}s</div>
          </div>
          <div className="config-item">
            <div className="config-label">Message Retention Period</div>
            <div className="config-value">{attributes.MessageRetentionPeriod}s</div>
          </div>
          <div className="config-item">
            <div className="config-label">Maximum Message Size</div>
            <div className="config-value">{attributes.MaximumMessageSize} bytes</div>
          </div>
          <div className="config-item">
            <div className="config-label">Queue ARN</div>
            <div className="config-value">{attributes.QueueArn}</div>
          </div>
        </div>
      </div>

      <MessageBrowser />
    </div>
  );
}
