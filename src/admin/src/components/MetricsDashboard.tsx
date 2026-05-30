import { useState, useEffect } from 'react';
import { LineChart, Line, XAxis, YAxis, CartesianGrid, Tooltip, Legend, ResponsiveContainer } from 'recharts';
import { fetchMetrics, fetchQueues, fetchQueueInspection } from '../api';
import './MetricsDashboard.css';

interface MetricDataPoint {
  timestamp: number;
  messagesSent: number;
  messagesReceived: number;
  messagesDeleted: number;
  queueDepth: number;
  wsSubscribers: number;
}

function parsePrometheusMetrics(text: string): Record<string, number> {
  const metrics: Record<string, number> = {};
  const lines = text.split('\n');

  for (const line of lines) {
    if (line.startsWith('#') || line.trim() === '') continue;

    const match = line.match(/^(\w+)(?:\{[^}]*\})?\s+([\d.]+)/);
    if (match) {
      const [, name, value] = match;
      metrics[name] = parseFloat(value);
    }
  }

  return metrics;
}

/**
 * Read a labeled gauge value for a specific `queue=` label out of the raw
 * Prometheus text. The bulk parser above strips labels (last-wins), which
 * collapses per-queue gauges; this helper preserves the dimensionality for
 * single-queue panels like the subscribers KPI.
 */
function readLabeledGaugeForQueue(text: string, metric: string, queue: string): number {
  const pattern = new RegExp(
    `^${metric}\\{[^}]*queue="${queue.replace(/[.*+?^${}()|[\\]\\\\]/g, '\\$&')}"[^}]*\\}\\s+([\\d.]+)`,
    'm',
  );
  const match = text.match(pattern);
  return match ? parseFloat(match[1]) : 0;
}

export default function MetricsDashboard() {
  const [selectedQueue, setSelectedQueue] = useState<string>('');
  const [queues, setQueues] = useState<string[]>([]);
  const [metricsHistory, setMetricsHistory] = useState<MetricDataPoint[]>([]);
  const [loading, setLoading] = useState(true);

  const loadQueues = async () => {
    try {
      const { queues: queueList } = await fetchQueues();
      setQueues(queueList);
      if (queueList.length > 0 && !selectedQueue) {
        setSelectedQueue(queueList[0]);
      }
    } catch (err) {
      console.error('Failed to load queues:', err);
    } finally {
      setLoading(false);
    }
  };

  const loadMetrics = async () => {
    if (!selectedQueue) return;

    try {
      const [metricsText, inspection] = await Promise.all([
        fetchMetrics(),
        fetchQueueInspection(selectedQueue),
      ]);

      const metrics = parsePrometheusMetrics(metricsText);

      const dataPoint: MetricDataPoint = {
        timestamp: Date.now(),
        messagesSent: metrics.messages_sent_total || 0,
        messagesReceived: metrics.messages_received_total || 0,
        messagesDeleted: metrics.messages_deleted_total || 0,
        queueDepth: inspection.total_messages,
        wsSubscribers: readLabeledGaugeForQueue(
          metricsText,
          'mq_websocket_subscribers',
          selectedQueue,
        ),
      };

      setMetricsHistory((prev) => {
        const newHistory = [...prev, dataPoint];
        // Keep last hour of data (60 minutes * 60 seconds / 5 second interval = 720 points)
        const oneHourAgo = Date.now() - 60 * 60 * 1000;
        return newHistory.filter((point) => point.timestamp > oneHourAgo);
      });
    } catch (err) {
      console.error('Failed to load metrics:', err);
    }
  };

  useEffect(() => {
    loadQueues();
  }, []);

  useEffect(() => {
    if (!selectedQueue) return;

    loadMetrics();
    const interval = setInterval(loadMetrics, 5000);
    return () => clearInterval(interval);
  }, [selectedQueue]);

  if (loading) {
    return <div className="loading">Loading metrics...</div>;
  }

  const chartData = metricsHistory.map((point) => ({
    time: new Date(point.timestamp).toLocaleTimeString(),
    'Messages Sent': point.messagesSent,
    'Messages Received': point.messagesReceived,
    'Messages Deleted': point.messagesDeleted,
    'Queue Depth': point.queueDepth,
    'WebSocket Subscribers': point.wsSubscribers,
  }));

  const currentSubscribers = metricsHistory.length
    ? metricsHistory[metricsHistory.length - 1].wsSubscribers
    : 0;

  return (
    <div className="metrics-dashboard">
      <h1>Metrics Dashboard</h1>

      <div className="queue-selector">
        <label>Select Queue:</label>
        <select value={selectedQueue} onChange={(e) => setSelectedQueue(e.target.value)}>
          {queues.map((queue) => (
            <option key={queue} value={queue}>
              {queue}
            </option>
          ))}
        </select>
      </div>

      {metricsHistory.length === 0 ? (
        <p className="no-data">Collecting metrics data...</p>
      ) : (
        <div className="charts-grid">
          <div className="chart-container">
            <h3>Message Throughput</h3>
            <ResponsiveContainer width="100%" height={300}>
              <LineChart data={chartData}>
                <CartesianGrid strokeDasharray="3 3" stroke="#3a3a3a" />
                <XAxis dataKey="time" stroke="#a0a0a0" />
                <YAxis stroke="#a0a0a0" />
                <Tooltip
                  contentStyle={{
                    backgroundColor: '#242424',
                    border: '1px solid #3a3a3a',
                    borderRadius: '4px',
                  }}
                />
                <Legend />
                <Line
                  type="monotone"
                  dataKey="Messages Sent"
                  stroke="#4a9eff"
                  strokeWidth={2}
                  dot={false}
                />
                <Line
                  type="monotone"
                  dataKey="Messages Received"
                  stroke="#4ade80"
                  strokeWidth={2}
                  dot={false}
                />
                <Line
                  type="monotone"
                  dataKey="Messages Deleted"
                  stroke="#ff6b6b"
                  strokeWidth={2}
                  dot={false}
                />
              </LineChart>
            </ResponsiveContainer>
          </div>

          <div className="chart-container">
            <h3>Queue Depth Over Time</h3>
            <ResponsiveContainer width="100%" height={300}>
              <LineChart data={chartData}>
                <CartesianGrid strokeDasharray="3 3" stroke="#3a3a3a" />
                <XAxis dataKey="time" stroke="#a0a0a0" />
                <YAxis stroke="#a0a0a0" />
                <Tooltip
                  contentStyle={{
                    backgroundColor: '#242424',
                    border: '1px solid #3a3a3a',
                    borderRadius: '4px',
                  }}
                />
                <Legend />
                <Line
                  type="monotone"
                  dataKey="Queue Depth"
                  stroke="#ff9e4a"
                  strokeWidth={2}
                  dot={false}
                />
              </LineChart>
            </ResponsiveContainer>
          </div>

          <div className="chart-container">
            <h3>WebSocket Subscribers ({currentSubscribers} live)</h3>
            <ResponsiveContainer width="100%" height={300}>
              <LineChart data={chartData}>
                <CartesianGrid strokeDasharray="3 3" stroke="#3a3a3a" />
                <XAxis dataKey="time" stroke="#a0a0a0" />
                <YAxis stroke="#a0a0a0" allowDecimals={false} />
                <Tooltip
                  contentStyle={{
                    backgroundColor: '#242424',
                    border: '1px solid #3a3a3a',
                    borderRadius: '4px',
                  }}
                />
                <Legend />
                <Line
                  type="stepAfter"
                  dataKey="WebSocket Subscribers"
                  stroke="#c084fc"
                  strokeWidth={2}
                  dot={false}
                />
              </LineChart>
            </ResponsiveContainer>
          </div>
        </div>
      )}
    </div>
  );
}
