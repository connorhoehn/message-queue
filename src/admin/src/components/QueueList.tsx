import { useState, useEffect } from 'react';
import { useNavigate } from 'react-router-dom';
import { fetchQueues, fetchQueueAttributes, fetchQueueInspection } from '../api';
import type { Queue } from '../types';
import './QueueList.css';

export default function QueueList() {
  const [queues, setQueues] = useState<Queue[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [filter, setFilter] = useState('');
  const navigate = useNavigate();

  const loadQueues = async () => {
    try {
      const { queues: queueNames } = await fetchQueues();

      const queueDetails = await Promise.all(
        queueNames.map(async (name) => {
          try {
            const [attrs, inspection] = await Promise.all([
              fetchQueueAttributes(name),
              fetchQueueInspection(name),
            ]);

            return {
              name,
              type: name.endsWith('.fifo') ? 'fifo' as const : 'standard' as const,
              depth: inspection.total_messages,
              in_flight: inspection.in_flight_messages,
              created_at: new Date().toISOString(),
            };
          } catch (err) {
            console.error(`Failed to load details for ${name}:`, err);
            return {
              name,
              type: 'standard' as const,
              depth: 0,
              in_flight: 0,
              created_at: new Date().toISOString(),
            };
          }
        })
      );

      setQueues(queueDetails);
      setError(null);
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to load queues');
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    loadQueues();
    const interval = setInterval(loadQueues, 2000);
    return () => clearInterval(interval);
  }, []);

  const filteredQueues = filter
    ? queues.filter((q) => q.name.toLowerCase().includes(filter.toLowerCase()))
    : queues;

  if (loading) {
    return <div className="loading">Loading queues...</div>;
  }

  if (error) {
    return <div className="error">Error: {error}</div>;
  }

  return (
    <div className="queue-list">
      <div className="queue-list-header">
        <h1>Queues</h1>
        <div className="header-actions">
          <input
            type="text"
            className="search-input"
            placeholder="Filter by name..."
            value={filter}
            onChange={(e) => setFilter(e.target.value)}
          />
          <button onClick={() => navigate('/queues/create')} className="btn-create">
            Create Queue
          </button>
        </div>
      </div>

      {filteredQueues.length === 0 ? (
        <p className="no-queues">No queues found</p>
      ) : (
        <table className="queue-table">
          <thead>
            <tr>
              <th>Name</th>
              <th>Type</th>
              <th>Depth</th>
              <th>In Flight</th>
              <th>DLQ Depth</th>
            </tr>
          </thead>
          <tbody>
            {filteredQueues.map((queue) => (
              <tr
                key={queue.name}
                onClick={() => navigate(`/queues/${queue.name}`)}
                className="clickable-row"
              >
                <td className="queue-name">{queue.name}</td>
                <td>
                  <span className={`type-badge ${queue.type}`}>
                    {queue.type.toUpperCase()}
                  </span>
                </td>
                <td>{queue.depth}</td>
                <td>{queue.in_flight}</td>
                <td>{queue.dlq_depth ?? '-'}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </div>
  );
}
