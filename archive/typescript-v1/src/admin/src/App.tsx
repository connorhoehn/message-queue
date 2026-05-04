import { BrowserRouter, Routes, Route, Link } from 'react-router-dom';
import QueueList from './components/QueueList';
import QueueDetail from './components/QueueDetail';
import DLQManager from './components/DLQManager';
import ConsumerGroupMonitor from './components/ConsumerGroupMonitor';
import MetricsDashboard from './components/MetricsDashboard';
import CreateQueueForm from './components/CreateQueueForm';

function Dashboard() {
  return (
    <div>
      <h1>Message Queue Dashboard</h1>
      <p>Welcome to the admin dashboard</p>
    </div>
  );
}

function Messages() {
  return (
    <div>
      <h1>Messages</h1>
      <p>Message browser interface</p>
    </div>
  );
}

function App() {
  return (
    <BrowserRouter>
      <div className="app">
        <nav className="sidebar">
          <h2>Message Queue</h2>
          <ul>
            <li><Link to="/">Dashboard</Link></li>
            <li><Link to="/queues">Queues</Link></li>
            <li><Link to="/dlq">DLQ</Link></li>
            <li><Link to="/consumers">Consumers</Link></li>
            <li><Link to="/metrics">Metrics</Link></li>
            <li><Link to="/messages">Messages</Link></li>
          </ul>
        </nav>
        <main className="content">
          <Routes>
            <Route path="/" element={<Dashboard />} />
            <Route path="/queues" element={<QueueList />} />
            <Route path="/queues/create" element={<CreateQueueForm />} />
            <Route path="/queues/:queueName" element={<QueueDetail />} />
            <Route path="/dlq" element={<DLQManager />} />
            <Route path="/consumers" element={<ConsumerGroupMonitor />} />
            <Route path="/metrics" element={<MetricsDashboard />} />
            <Route path="/messages" element={<Messages />} />
          </Routes>
        </main>
      </div>
    </BrowserRouter>
  );
}

export default App;
