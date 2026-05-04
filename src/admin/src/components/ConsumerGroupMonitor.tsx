import { useState, useEffect } from 'react';
import { fetchConsumerGroup, fetchConsumerGroupOffsets, fetchQueueInspection } from '../api';
import './ConsumerGroupMonitor.css';

interface ConsumerGroupInfo {
  groupId: string;
  consumers: string[];
  assignments: Array<{ consumer_id: string; partitions: number[] }>;
  offsets: Record<string, number>;
  lag: number;
  healthy: boolean;
}

export default function ConsumerGroupMonitor() {
  const [groupId, setGroupId] = useState('');
  const [groupInfo, setGroupInfo] = useState<ConsumerGroupInfo | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const loadGroupInfo = async () => {
    if (!groupId) return;

    setLoading(true);
    setError(null);

    try {
      const [info, offsetsRes] = await Promise.all([
        fetchConsumerGroup(groupId),
        fetchConsumerGroupOffsets(groupId),
      ]);

      // Calculate lag (simplified - would need queue depth per partition)
      const totalOffset = Object.values(offsetsRes.offsets).reduce((sum, offset) => sum + offset, 0);
      const lag = 0; // Placeholder - real calculation would need queue depth

      setGroupInfo({
        groupId,
        consumers: info.consumers,
        assignments: info.assignments,
        offsets: offsetsRes.offsets,
        lag,
        healthy: info.consumers.length > 0,
      });
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to load consumer group');
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    if (!groupId) return;

    loadGroupInfo();
    const interval = setInterval(loadGroupInfo, 3000);
    return () => clearInterval(interval);
  }, [groupId]);

  const handleSubmit = (e: React.FormEvent) => {
    e.preventDefault();
    loadGroupInfo();
  };

  return (
    <div className="consumer-group-monitor">
      <h1>Consumer Group Monitor</h1>

      <form onSubmit={handleSubmit} className="group-id-form">
        <input
          type="text"
          value={groupId}
          onChange={(e) => setGroupId(e.target.value)}
          placeholder="Enter consumer group ID"
          className="group-id-input"
        />
        <button type="submit" className="btn-monitor" disabled={!groupId || loading}>
          {loading ? 'Loading...' : 'Monitor'}
        </button>
      </form>

      {error && <div className="alert alert-error">{error}</div>}

      {groupInfo && (
        <div className="group-details">
          <div className="group-header">
            <h2>{groupInfo.groupId}</h2>
            <span className={`health-badge ${groupInfo.healthy ? 'healthy' : 'unhealthy'}`}>
              {groupInfo.healthy ? 'Healthy' : 'Unhealthy'}
            </span>
          </div>

          <div className="stats-row">
            <div className="stat-box">
              <div className="stat-label">Consumers</div>
              <div className="stat-value">{groupInfo.consumers.length}</div>
            </div>
            <div className="stat-box">
              <div className="stat-label">Total Lag</div>
              <div className="stat-value">{groupInfo.lag}</div>
            </div>
            <div className="stat-box">
              <div className="stat-label">Partitions</div>
              <div className="stat-value">{Object.keys(groupInfo.offsets).length}</div>
            </div>
          </div>

          <div className="members-section">
            <h3>Group Members</h3>
            {groupInfo.consumers.length === 0 ? (
              <p className="no-members">No active consumers</p>
            ) : (
              <div className="members-list">
                {groupInfo.consumers.map((consumerId) => {
                  const assignment = groupInfo.assignments.find(
                    (a) => a.consumer_id === consumerId
                  );
                  return (
                    <div key={consumerId} className="member-card">
                      <div className="member-id">{consumerId}</div>
                      <div className="member-partitions">
                        Partitions: {assignment?.partitions.join(', ') || 'None'}
                      </div>
                    </div>
                  );
                })}
              </div>
            )}
          </div>

          <div className="offsets-section">
            <h3>Committed Offsets</h3>
            {Object.keys(groupInfo.offsets).length === 0 ? (
              <p className="no-offsets">No offsets committed</p>
            ) : (
              <table className="offsets-table">
                <thead>
                  <tr>
                    <th>Partition</th>
                    <th>Committed Offset</th>
                    <th>Lag</th>
                  </tr>
                </thead>
                <tbody>
                  {Object.entries(groupInfo.offsets).map(([partition, offset]) => (
                    <tr key={partition}>
                      <td>{partition}</td>
                      <td>{offset}</td>
                      <td>-</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}
          </div>
        </div>
      )}
    </div>
  );
}
