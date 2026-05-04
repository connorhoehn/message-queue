import { useState } from 'react';
import { useNavigate } from 'react-router-dom';
import { createQueue } from '../api';
import './CreateQueueForm.css';

export default function CreateQueueForm() {
  const navigate = useNavigate();
  const [formData, setFormData] = useState({
    queueName: '',
    queueType: 'standard',
    visibilityTimeout: '30',
    retentionPeriod: '345600',
    delaySeconds: '0',
    maxMessageSize: '262144',
  });
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [success, setSuccess] = useState<string | null>(null);

  const validateForm = (): string | null => {
    if (!formData.queueName) {
      return 'Queue name is required';
    }

    if (formData.queueName.length < 1 || formData.queueName.length > 80) {
      return 'Queue name must be between 1 and 80 characters';
    }

    if (!/^[a-zA-Z0-9-_]+$/.test(formData.queueName)) {
      return 'Queue name can only contain alphanumeric characters, hyphens, and underscores';
    }

    if (formData.queueType === 'fifo' && !formData.queueName.endsWith('.fifo')) {
      return 'FIFO queue names must end with .fifo';
    }

    const visibilityTimeout = parseInt(formData.visibilityTimeout, 10);
    if (visibilityTimeout < 0 || visibilityTimeout > 43200) {
      return 'Visibility timeout must be between 0 and 43200 seconds';
    }

    const retentionPeriod = parseInt(formData.retentionPeriod, 10);
    if (retentionPeriod < 60 || retentionPeriod > 1209600) {
      return 'Retention period must be between 60 and 1209600 seconds';
    }

    const delaySeconds = parseInt(formData.delaySeconds, 10);
    if (delaySeconds < 0 || delaySeconds > 900) {
      return 'Delay seconds must be between 0 and 900';
    }

    return null;
  };

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();

    const validationError = validateForm();
    if (validationError) {
      setError(validationError);
      return;
    }

    setLoading(true);
    setError(null);
    setSuccess(null);

    try {
      await createQueue({
        queue_name: formData.queueName,
        configuration: {
          fifo_queue: formData.queueType === 'fifo',
          visibility_timeout_seconds: parseInt(formData.visibilityTimeout, 10),
          message_retention_period_seconds: parseInt(formData.retentionPeriod, 10),
          delay_seconds: parseInt(formData.delaySeconds, 10),
          max_message_size_bytes: parseInt(formData.maxMessageSize, 10),
        },
      });

      setSuccess(`Queue "${formData.queueName}" created successfully!`);
      setTimeout(() => {
        navigate('/queues');
      }, 1500);
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to create queue');
    } finally {
      setLoading(false);
    }
  };

  return (
    <div className="create-queue-form">
      <h1>Create Queue</h1>

      {error && <div className="toast toast-error">{error}</div>}
      {success && <div className="toast toast-success">{success}</div>}

      <form onSubmit={handleSubmit} className="queue-form">
        <div className="form-section">
          <h3>Basic Configuration</h3>

          <div className="form-field">
            <label htmlFor="queueName">Queue Name *</label>
            <input
              id="queueName"
              type="text"
              value={formData.queueName}
              onChange={(e) => setFormData({ ...formData, queueName: e.target.value })}
              placeholder="my-queue"
              required
            />
            <small>1-80 alphanumeric characters, hyphens, or underscores</small>
          </div>

          <div className="form-field">
            <label htmlFor="queueType">Queue Type</label>
            <select
              id="queueType"
              value={formData.queueType}
              onChange={(e) => setFormData({ ...formData, queueType: e.target.value })}
            >
              <option value="standard">Standard</option>
              <option value="fifo">FIFO (name must end with .fifo)</option>
            </select>
          </div>
        </div>

        <div className="form-section">
          <h3>Message Settings</h3>

          <div className="form-field">
            <label htmlFor="visibilityTimeout">Visibility Timeout (seconds)</label>
            <input
              id="visibilityTimeout"
              type="number"
              value={formData.visibilityTimeout}
              onChange={(e) => setFormData({ ...formData, visibilityTimeout: e.target.value })}
              min="0"
              max="43200"
            />
            <small>0-43200 seconds (0 seconds - 12 hours)</small>
          </div>

          <div className="form-field">
            <label htmlFor="retentionPeriod">Message Retention Period (seconds)</label>
            <input
              id="retentionPeriod"
              type="number"
              value={formData.retentionPeriod}
              onChange={(e) => setFormData({ ...formData, retentionPeriod: e.target.value })}
              min="60"
              max="1209600"
            />
            <small>60-1209600 seconds (1 minute - 14 days)</small>
          </div>

          <div className="form-field">
            <label htmlFor="delaySeconds">Default Delay (seconds)</label>
            <input
              id="delaySeconds"
              type="number"
              value={formData.delaySeconds}
              onChange={(e) => setFormData({ ...formData, delaySeconds: e.target.value })}
              min="0"
              max="900"
            />
            <small>0-900 seconds (0-15 minutes)</small>
          </div>

          <div className="form-field">
            <label htmlFor="maxMessageSize">Maximum Message Size (bytes)</label>
            <input
              id="maxMessageSize"
              type="number"
              value={formData.maxMessageSize}
              onChange={(e) => setFormData({ ...formData, maxMessageSize: e.target.value })}
              min="1024"
              max="262144"
            />
            <small>1024-262144 bytes (1KB - 256KB)</small>
          </div>
        </div>

        <div className="form-actions">
          <button type="button" onClick={() => navigate('/queues')} className="btn-cancel">
            Cancel
          </button>
          <button type="submit" disabled={loading} className="btn-submit">
            {loading ? 'Creating...' : 'Create Queue'}
          </button>
        </div>
      </form>
    </div>
  );
}
