import { useState, useEffect } from 'react';
import { useParams, useNavigate } from 'react-router-dom';
import { fetchQueueAttributes, setQueueAttributes } from '../api';
import './QueueSettings.css';

interface QueueAttributes {
  visibility_timeout_seconds?: number;
  message_retention_period_seconds?: number;
  max_message_size_bytes?: number;
  receive_wait_time_seconds?: number;
  delay_seconds?: number;
  redrive_policy?: {
    dead_letter_target_arn: string;
    max_receive_count: number;
  };
}

function QueueSettings() {
  const { queueName } = useParams<{ queueName: string }>();
  const navigate = useNavigate();
  const [attributes, setAttributes] = useState<QueueAttributes>({});
  const [originalAttributes, setOriginalAttributes] = useState<QueueAttributes>({});
  const [loading, setLoading] = useState(true);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [success, setSuccess] = useState(false);
  const [showConfirmation, setShowConfirmation] = useState(false);

  useEffect(() => {
    loadAttributes();
  }, [queueName]);

  const loadAttributes = async () => {
    if (!queueName) return;

    try {
      setLoading(true);
      setError(null);
      const response = await fetchQueueAttributes(queueName);
      const attrs = response.attributes as unknown as QueueAttributes;
      setAttributes(attrs);
      setOriginalAttributes(attrs);
    } catch (err: any) {
      setError(err.message || 'Failed to load queue attributes');
    } finally {
      setLoading(false);
    }
  };

  const hasDestructiveChanges = (): boolean => {
    // Reducing retention period or max message size could cause data loss
    if (
      attributes.message_retention_period_seconds &&
      originalAttributes.message_retention_period_seconds &&
      attributes.message_retention_period_seconds < originalAttributes.message_retention_period_seconds
    ) {
      return true;
    }

    if (
      attributes.max_message_size_bytes &&
      originalAttributes.max_message_size_bytes &&
      attributes.max_message_size_bytes < originalAttributes.max_message_size_bytes
    ) {
      return true;
    }

    return false;
  };

  const handleSave = async () => {
    if (hasDestructiveChanges() && !showConfirmation) {
      setShowConfirmation(true);
      return;
    }

    if (!queueName) return;

    try {
      setSaving(true);
      setError(null);
      await setQueueAttributes(queueName, attributes as any);
      setSuccess(true);
      setOriginalAttributes(attributes);
      setShowConfirmation(false);

      setTimeout(() => {
        setSuccess(false);
      }, 3000);
    } catch (err: any) {
      setError(err.message || 'Failed to save attributes');
    } finally {
      setSaving(false);
    }
  };

  const handleCancel = () => {
    setAttributes(originalAttributes);
    setShowConfirmation(false);
    setError(null);
  };

  const updateAttribute = (key: keyof QueueAttributes, value: number) => {
    setAttributes((prev) => ({
      ...prev,
      [key]: value,
    }));
  };

  if (loading) {
    return <div className="queue-settings loading">Loading queue settings...</div>;
  }

  if (error && !attributes.visibility_timeout_seconds) {
    return (
      <div className="queue-settings error">
        <h2>Error</h2>
        <p>{error}</p>
        <button onClick={() => navigate('/queues')}>Back to Queues</button>
      </div>
    );
  }

  return (
    <div className="queue-settings">
      <div className="settings-header">
        <h2>Queue Settings: {queueName}</h2>
        <button className="back-button" onClick={() => navigate(`/queues/${queueName}`)}>
          Back to Queue Detail
        </button>
      </div>

      {error && <div className="error-banner">{error}</div>}
      {success && <div className="success-banner">Settings saved successfully!</div>}

      <div className="settings-form">
        <div className="form-group">
          <label htmlFor="visibility_timeout">
            Visibility Timeout (seconds)
            <span className="help-text">Time a message is invisible after being received</span>
          </label>
          <input
            id="visibility_timeout"
            type="number"
            min="0"
            max="43200"
            value={attributes.visibility_timeout_seconds || 30}
            onChange={(e) => updateAttribute('visibility_timeout_seconds', parseInt(e.target.value, 10))}
          />
        </div>

        <div className="form-group">
          <label htmlFor="retention_period">
            Message Retention Period (seconds)
            <span className="help-text">How long messages are kept in the queue</span>
          </label>
          <input
            id="retention_period"
            type="number"
            min="60"
            max="1209600"
            value={attributes.message_retention_period_seconds || 345600}
            onChange={(e) => updateAttribute('message_retention_period_seconds', parseInt(e.target.value, 10))}
          />
        </div>

        <div className="form-group">
          <label htmlFor="max_message_size">
            Max Message Size (bytes)
            <span className="help-text">Maximum size of a single message</span>
          </label>
          <input
            id="max_message_size"
            type="number"
            min="1024"
            max="262144"
            value={attributes.max_message_size_bytes || 262144}
            onChange={(e) => updateAttribute('max_message_size_bytes', parseInt(e.target.value, 10))}
          />
        </div>

        <div className="form-group">
          <label htmlFor="receive_wait_time">
            Receive Wait Time (seconds)
            <span className="help-text">Long polling wait time for ReceiveMessage</span>
          </label>
          <input
            id="receive_wait_time"
            type="number"
            min="0"
            max="20"
            value={attributes.receive_wait_time_seconds || 0}
            onChange={(e) => updateAttribute('receive_wait_time_seconds', parseInt(e.target.value, 10))}
          />
        </div>

        <div className="form-group">
          <label htmlFor="delay_seconds">
            Delay Seconds
            <span className="help-text">Default delay for new messages</span>
          </label>
          <input
            id="delay_seconds"
            type="number"
            min="0"
            max="900"
            value={attributes.delay_seconds || 0}
            onChange={(e) => updateAttribute('delay_seconds', parseInt(e.target.value, 10))}
          />
        </div>

        <div className="form-actions">
          <button className="save-button" onClick={handleSave} disabled={saving}>
            {saving ? 'Saving...' : 'Save Changes'}
          </button>
          <button className="cancel-button" onClick={handleCancel} disabled={saving}>
            Cancel
          </button>
        </div>
      </div>

      {showConfirmation && (
        <div className="confirmation-modal">
          <div className="modal-content">
            <h3>Confirm Destructive Changes</h3>
            <p>
              You are about to make changes that could result in data loss:
            </p>
            <ul>
              {attributes.message_retention_period_seconds &&
                originalAttributes.message_retention_period_seconds &&
                attributes.message_retention_period_seconds < originalAttributes.message_retention_period_seconds && (
                  <li>
                    Reducing retention period from {originalAttributes.message_retention_period_seconds}s to{' '}
                    {attributes.message_retention_period_seconds}s may delete old messages.
                  </li>
                )}
              {attributes.max_message_size_bytes &&
                originalAttributes.max_message_size_bytes &&
                attributes.max_message_size_bytes < originalAttributes.max_message_size_bytes && (
                  <li>
                    Reducing max message size from {originalAttributes.max_message_size_bytes} bytes to{' '}
                    {attributes.max_message_size_bytes} bytes may cause future sends to fail.
                  </li>
                )}
            </ul>
            <p>Are you sure you want to proceed?</p>
            <div className="modal-actions">
              <button className="confirm-button" onClick={handleSave} disabled={saving}>
                {saving ? 'Saving...' : 'Yes, Proceed'}
              </button>
              <button className="cancel-button" onClick={() => setShowConfirmation(false)} disabled={saving}>
                Cancel
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}

export default QueueSettings;
