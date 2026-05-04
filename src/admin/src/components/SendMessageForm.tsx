import { useState, useEffect } from 'react';
import { fetchQueues } from '../api';
import './SendMessageForm.css';

interface MessageAttribute {
  key: string;
  value: string;
}

function SendMessageForm() {
  const [queues, setQueues] = useState<string[]>([]);
  const [selectedQueue, setSelectedQueue] = useState('');
  const [messageBody, setMessageBody] = useState('');
  const [attributes, setAttributes] = useState<MessageAttribute[]>([]);
  const [delaySeconds, setDelaySeconds] = useState(0);
  const [sending, setSending] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [response, setResponse] = useState<{ message_id: string } | null>(null);

  useEffect(() => {
    loadQueues();
  }, []);

  const loadQueues = async () => {
    try {
      const result = await fetchQueues();
      setQueues(result.queues);
      if (result.queues.length > 0) {
        setSelectedQueue(result.queues[0]);
      }
    } catch (err: any) {
      setError(err.message || 'Failed to load queues');
    }
  };

  const addAttribute = () => {
    setAttributes([...attributes, { key: '', value: '' }]);
  };

  const removeAttribute = (index: number) => {
    setAttributes(attributes.filter((_, i) => i !== index));
  };

  const updateAttribute = (index: number, field: 'key' | 'value', value: string) => {
    const updated = [...attributes];
    updated[index][field] = value;
    setAttributes(updated);
  };

  const handleSend = async () => {
    if (!selectedQueue) {
      setError('Please select a queue');
      return;
    }

    if (!messageBody.trim()) {
      setError('Message body cannot be empty');
      return;
    }

    // Validate JSON if body looks like JSON
    if (messageBody.trim().startsWith('{') || messageBody.trim().startsWith('[')) {
      try {
        JSON.parse(messageBody);
      } catch {
        setError('Message body appears to be JSON but is invalid. Please fix or send as plain text.');
        return;
      }
    }

    try {
      setSending(true);
      setError(null);
      setResponse(null);

      const messageAttributes: Record<string, string> = {};
      attributes.forEach((attr) => {
        if (attr.key.trim()) {
          messageAttributes[attr.key] = attr.value;
        }
      });

      const payload: any = {
        message_body: messageBody,
      };

      if (Object.keys(messageAttributes).length > 0) {
        payload.message_attributes = messageAttributes;
      }

      if (delaySeconds > 0) {
        payload.delay_seconds = delaySeconds;
      }

      const res = await fetch(`/api/v1/queues/${selectedQueue}/messages`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
      });

      if (!res.ok) {
        const errorText = await res.text();
        throw new Error(errorText || `HTTP ${res.status}`);
      }

      const result = await res.json();
      setResponse(result);
      setMessageBody('');
      setAttributes([]);
      setDelaySeconds(0);
    } catch (err: any) {
      setError(err.message || 'Failed to send message');
    } finally {
      setSending(false);
    }
  };

  const formatBody = () => {
    try {
      const parsed = JSON.parse(messageBody);
      setMessageBody(JSON.stringify(parsed, null, 2));
    } catch {
      // Not valid JSON, ignore
    }
  };

  return (
    <div className="send-message-form">
      <h2>Send Test Message</h2>

      {error && <div className="error-banner">{error}</div>}
      {response && (
        <div className="success-banner">
          Message sent successfully!
          <div className="response-detail">
            <strong>Message ID:</strong> {response.message_id}
          </div>
        </div>
      )}

      <div className="form-section">
        <label htmlFor="queue-selector">
          Queue
          <span className="required">*</span>
        </label>
        <select
          id="queue-selector"
          value={selectedQueue}
          onChange={(e) => setSelectedQueue(e.target.value)}
          disabled={sending || queues.length === 0}
        >
          {queues.length === 0 && <option>No queues available</option>}
          {queues.map((q) => (
            <option key={q} value={q}>
              {q}
            </option>
          ))}
        </select>
      </div>

      <div className="form-section">
        <label htmlFor="message-body">
          Message Body
          <span className="required">*</span>
          <span className="help-text">Plain text or JSON</span>
        </label>
        <div className="textarea-controls">
          <button
            type="button"
            className="format-button"
            onClick={formatBody}
            disabled={sending}
            title="Format as JSON (if valid)"
          >
            Format JSON
          </button>
        </div>
        <textarea
          id="message-body"
          value={messageBody}
          onChange={(e) => setMessageBody(e.target.value)}
          disabled={sending}
          rows={10}
          placeholder='{"key": "value"} or plain text'
          className="json-textarea"
        />
      </div>

      <div className="form-section">
        <label>
          Message Attributes
          <span className="help-text">Optional key-value pairs</span>
        </label>
        <div className="attributes-list">
          {attributes.map((attr, index) => (
            <div key={index} className="attribute-row">
              <input
                type="text"
                placeholder="Key"
                value={attr.key}
                onChange={(e) => updateAttribute(index, 'key', e.target.value)}
                disabled={sending}
              />
              <input
                type="text"
                placeholder="Value"
                value={attr.value}
                onChange={(e) => updateAttribute(index, 'value', e.target.value)}
                disabled={sending}
              />
              <button
                type="button"
                className="remove-button"
                onClick={() => removeAttribute(index)}
                disabled={sending}
              >
                ×
              </button>
            </div>
          ))}
        </div>
        <button type="button" className="add-attribute-button" onClick={addAttribute} disabled={sending}>
          + Add Attribute
        </button>
      </div>

      <div className="form-section">
        <label htmlFor="delay-seconds">
          Delay Seconds
          <span className="help-text">Delay before message becomes available</span>
        </label>
        <input
          id="delay-seconds"
          type="number"
          min="0"
          max="900"
          value={delaySeconds}
          onChange={(e) => setDelaySeconds(parseInt(e.target.value, 10) || 0)}
          disabled={sending}
        />
      </div>

      <div className="form-actions">
        <button className="send-button" onClick={handleSend} disabled={sending || !selectedQueue}>
          {sending ? 'Sending...' : 'Send Message'}
        </button>
      </div>
    </div>
  );
}

export default SendMessageForm;
