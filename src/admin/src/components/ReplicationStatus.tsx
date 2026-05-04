import { useState, useEffect } from 'react';
import { LineChart, Line, XAxis, YAxis, CartesianGrid, Tooltip, Legend, ResponsiveContainer } from 'recharts';

interface ReplicationStatus {
  enabled: boolean;
  sourceClusterId: string;
  targetClusterId: string;
  replicationLagSeconds: number;
  pendingMutationsCount: number;
  lastSuccessfulReplication: string;
}

interface LagDataPoint {
  timestamp: string;
  lag: number;
}

export default function ReplicationStatus() {
  const [status, setStatus] = useState<ReplicationStatus | null>(null);
  const [lagHistory, setLagHistory] = useState<LagDataPoint[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    const fetchReplicationStatus = async () => {
      try {
        const response = await fetch('/api/v1/replication/status');
        if (!response.ok) {
          throw new Error(`HTTP ${response.status}: ${response.statusText}`);
        }
        const data = await response.json();
        setStatus(data);
        setError(null);

        // Add current lag to history
        if (data.enabled) {
          const now = new Date().toLocaleTimeString();
          setLagHistory((prev) => {
            const updated = [...prev, { timestamp: now, lag: data.replicationLagSeconds }];
            // Keep last 20 data points
            return updated.slice(-20);
          });
        }
      } catch (err: any) {
        setError(err.message);
      } finally {
        setLoading(false);
      }
    };

    fetchReplicationStatus();
    const interval = setInterval(fetchReplicationStatus, 5000);

    return () => clearInterval(interval);
  }, []);

  if (loading) {
    return <div className="loading">Loading replication status...</div>;
  }

  if (error) {
    return (
      <div className="error">
        <h2>Replication Status</h2>
        <p className="error-message">Failed to fetch replication status: {error}</p>
        <p className="error-hint">
          The replication API may not be available yet. This feature requires cross-DC replication to be configured.
        </p>
      </div>
    );
  }

  if (!status) {
    return <div className="error">No replication data available</div>;
  }

  if (!status.enabled) {
    return (
      <div className="replication-status">
        <h2>Replication Status</h2>
        <div className="info-message">
          Cross-DC replication is currently disabled.
        </div>
      </div>
    );
  }

  const lagThresholdWarning = 10;
  const lagThresholdCritical = 30;
  const lagStatus =
    status.replicationLagSeconds > lagThresholdCritical ? 'critical' :
    status.replicationLagSeconds > lagThresholdWarning ? 'warning' :
    'healthy';

  const lastReplicated = status.lastSuccessfulReplication
    ? new Date(status.lastSuccessfulReplication).toLocaleString()
    : 'Never';

  return (
    <div className="replication-status">
      <h2>Replication Status</h2>

      <div className="status-overview">
        <div className="status-card">
          <span className="label">Source Cluster</span>
          <span className="value">{status.sourceClusterId}</span>
        </div>
        <div className="status-card">
          <span className="label">Target Cluster</span>
          <span className="value">{status.targetClusterId}</span>
        </div>
        <div className={`status-card lag-${lagStatus}`}>
          <span className="label">Replication Lag</span>
          <span className="value">{status.replicationLagSeconds}s</span>
          {lagStatus === 'warning' && <span className="status-icon">⚠️</span>}
          {lagStatus === 'critical' && <span className="status-icon">🔴</span>}
        </div>
        <div className="status-card">
          <span className="label">Pending Mutations</span>
          <span className="value">{status.pendingMutationsCount}</span>
        </div>
      </div>

      <div className="last-replicated">
        <strong>Last Successful Replication:</strong> {lastReplicated}
      </div>

      {lagHistory.length > 0 && (
        <div className="lag-chart">
          <h3>Replication Lag Over Time</h3>
          <ResponsiveContainer width="100%" height={300}>
            <LineChart data={lagHistory}>
              <CartesianGrid strokeDasharray="3 3" />
              <XAxis dataKey="timestamp" />
              <YAxis label={{ value: 'Lag (seconds)', angle: -90, position: 'insideLeft' }} />
              <Tooltip />
              <Legend />
              <Line
                type="monotone"
                dataKey="lag"
                stroke="#8884d8"
                name="Replication Lag (s)"
                strokeWidth={2}
              />
            </LineChart>
          </ResponsiveContainer>
        </div>
      )}

      {lagStatus !== 'healthy' && (
        <div className={`alert alert-${lagStatus}`}>
          {lagStatus === 'warning' && (
            <p>⚠️ Replication lag is elevated ({status.replicationLagSeconds}s). Monitor for increases.</p>
          )}
          {lagStatus === 'critical' && (
            <p>🔴 Critical replication lag ({status.replicationLagSeconds}s). Target cluster may be significantly behind.</p>
          )}
        </div>
      )}

      <style>{`
        .replication-status {
          padding: 20px;
        }

        .status-overview {
          display: grid;
          grid-template-columns: repeat(auto-fit, minmax(200px, 1fr));
          gap: 20px;
          margin-bottom: 30px;
        }

        .status-card {
          background: white;
          border: 1px solid #dee2e6;
          border-radius: 8px;
          padding: 20px;
          position: relative;
        }

        .status-card.lag-warning {
          border-color: #ffc107;
          background: #fff3cd;
        }

        .status-card.lag-critical {
          border-color: #dc3545;
          background: #f8d7da;
        }

        .status-card .label {
          display: block;
          font-size: 12px;
          color: #6c757d;
          margin-bottom: 8px;
          text-transform: uppercase;
          letter-spacing: 0.5px;
        }

        .status-card .value {
          display: block;
          font-size: 28px;
          font-weight: bold;
          color: #212529;
        }

        .status-card .status-icon {
          position: absolute;
          top: 10px;
          right: 10px;
          font-size: 24px;
        }

        .last-replicated {
          background: #f8f9fa;
          padding: 15px;
          border-radius: 4px;
          margin-bottom: 30px;
        }

        .lag-chart {
          background: white;
          padding: 20px;
          border: 1px solid #dee2e6;
          border-radius: 8px;
          margin-bottom: 20px;
        }

        .lag-chart h3 {
          margin-top: 0;
          margin-bottom: 20px;
          font-size: 16px;
        }

        .alert {
          padding: 15px;
          border-radius: 4px;
          margin-bottom: 20px;
        }

        .alert-warning {
          background: #fff3cd;
          border: 1px solid #ffc107;
          color: #856404;
        }

        .alert-critical {
          background: #f8d7da;
          border: 1px solid #dc3545;
          color: #721c24;
        }

        .alert p {
          margin: 0;
        }

        .info-message {
          background: #d1ecf1;
          border: 1px solid #bee5eb;
          padding: 15px;
          border-radius: 4px;
          color: #0c5460;
        }

        .loading, .error {
          padding: 20px;
        }

        .error-message {
          color: #dc3545;
          margin: 10px 0;
        }

        .error-hint {
          color: #6c757d;
          font-size: 14px;
          margin-top: 10px;
        }
      `}</style>
    </div>
  );
}
