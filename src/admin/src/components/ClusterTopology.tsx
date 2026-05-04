import { useState, useEffect } from 'react';

interface Node {
  id: string;
  role: 'leader' | 'follower';
  state: 'connected' | 'disconnected';
  shards: string[];
  peerCount: number;
}

interface ClusterStatus {
  nodes: Node[];
  replicaCount: number;
  rebalanceInProgress: boolean;
  leaderElected: boolean;
}

export default function ClusterTopology() {
  const [clusterStatus, setClusterStatus] = useState<ClusterStatus | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    const fetchClusterStatus = async () => {
      try {
        const response = await fetch('/api/v1/cluster/status');
        if (!response.ok) {
          throw new Error(`HTTP ${response.status}: ${response.statusText}`);
        }
        const data = await response.json();
        setClusterStatus(data);
        setError(null);
      } catch (err: any) {
        setError(err.message);
      } finally {
        setLoading(false);
      }
    };

    fetchClusterStatus();
    const interval = setInterval(fetchClusterStatus, 5000);

    return () => clearInterval(interval);
  }, []);

  if (loading) {
    return <div className="loading">Loading cluster topology...</div>;
  }

  if (error) {
    return (
      <div className="error">
        <h2>Cluster Topology</h2>
        <p className="error-message">Failed to fetch cluster status: {error}</p>
        <p className="error-hint">
          The cluster API may not be available yet. This feature requires cluster mode to be enabled.
        </p>
      </div>
    );
  }

  if (!clusterStatus) {
    return <div className="error">No cluster data available</div>;
  }

  const warnings = [];
  if (clusterStatus.nodes.length < clusterStatus.replicaCount) {
    warnings.push(`Node count (${clusterStatus.nodes.length}) is less than replica count (${clusterStatus.replicaCount})`);
  }
  if (!clusterStatus.leaderElected) {
    warnings.push('No leader elected');
  }
  if (clusterStatus.rebalanceInProgress) {
    warnings.push('Rebalance in progress');
  }

  return (
    <div className="cluster-topology">
      <h2>Cluster Topology</h2>

      {warnings.length > 0 && (
        <div className="warnings">
          {warnings.map((warning, index) => (
            <div key={index} className="warning-message">
              ⚠️ {warning}
            </div>
          ))}
        </div>
      )}

      <div className="cluster-overview">
        <div className="cluster-stat">
          <span className="label">Total Nodes:</span>
          <span className="value">{clusterStatus.nodes.length}</span>
        </div>
        <div className="cluster-stat">
          <span className="label">Replica Count:</span>
          <span className="value">{clusterStatus.replicaCount}</span>
        </div>
        <div className="cluster-stat">
          <span className="label">Leader Elected:</span>
          <span className="value">{clusterStatus.leaderElected ? 'Yes' : 'No'}</span>
        </div>
      </div>

      <div className="node-grid">
        {clusterStatus.nodes.map((node) => (
          <div key={node.id} className={`node-card ${node.role} ${node.state}`}>
            <div className="node-header">
              <h3>{node.id}</h3>
              <span className={`role-badge ${node.role}`}>{node.role}</span>
            </div>
            <div className="node-details">
              <div className="node-detail">
                <span className="label">State:</span>
                <span className={`value state-${node.state}`}>{node.state}</span>
              </div>
              <div className="node-detail">
                <span className="label">Peers:</span>
                <span className="value">{node.peerCount}</span>
              </div>
              <div className="node-detail">
                <span className="label">Shards:</span>
                <span className="value">{node.shards.length}</span>
              </div>
            </div>
            {node.shards.length > 0 && (
              <div className="shard-list">
                {node.shards.map((shard, index) => (
                  <div key={index} className="shard-block" title={shard}>
                    {shard}
                  </div>
                ))}
              </div>
            )}
          </div>
        ))}
      </div>

      <style>{`
        .cluster-topology {
          padding: 20px;
        }

        .warnings {
          margin-bottom: 20px;
        }

        .warning-message {
          background: #fff3cd;
          border: 1px solid #ffc107;
          padding: 10px;
          margin-bottom: 10px;
          border-radius: 4px;
          color: #856404;
        }

        .cluster-overview {
          display: flex;
          gap: 20px;
          margin-bottom: 30px;
          flex-wrap: wrap;
        }

        .cluster-stat {
          background: #f8f9fa;
          padding: 15px;
          border-radius: 8px;
          min-width: 150px;
        }

        .cluster-stat .label {
          display: block;
          font-size: 12px;
          color: #6c757d;
          margin-bottom: 5px;
        }

        .cluster-stat .value {
          display: block;
          font-size: 24px;
          font-weight: bold;
          color: #212529;
        }

        .node-grid {
          display: grid;
          grid-template-columns: repeat(auto-fill, minmax(300px, 1fr));
          gap: 20px;
        }

        .node-card {
          background: white;
          border: 2px solid #dee2e6;
          border-radius: 8px;
          padding: 15px;
        }

        .node-card.leader {
          border-color: #28a745;
        }

        .node-card.disconnected {
          opacity: 0.6;
          border-color: #dc3545;
        }

        .node-header {
          display: flex;
          justify-content: space-between;
          align-items: center;
          margin-bottom: 15px;
          padding-bottom: 10px;
          border-bottom: 1px solid #dee2e6;
        }

        .node-header h3 {
          margin: 0;
          font-size: 16px;
        }

        .role-badge {
          padding: 4px 8px;
          border-radius: 4px;
          font-size: 12px;
          font-weight: bold;
          text-transform: uppercase;
        }

        .role-badge.leader {
          background: #28a745;
          color: white;
        }

        .role-badge.follower {
          background: #6c757d;
          color: white;
        }

        .node-details {
          margin-bottom: 15px;
        }

        .node-detail {
          display: flex;
          justify-content: space-between;
          margin-bottom: 8px;
        }

        .node-detail .label {
          color: #6c757d;
          font-size: 14px;
        }

        .node-detail .value {
          font-weight: 500;
        }

        .state-connected {
          color: #28a745;
        }

        .state-disconnected {
          color: #dc3545;
        }

        .shard-list {
          display: flex;
          flex-wrap: wrap;
          gap: 5px;
          margin-top: 10px;
        }

        .shard-block {
          background: #e9ecef;
          padding: 4px 8px;
          border-radius: 4px;
          font-size: 12px;
          font-family: monospace;
          max-width: 100px;
          overflow: hidden;
          text-overflow: ellipsis;
          white-space: nowrap;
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
