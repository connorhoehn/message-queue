import { BrowserRouter, Routes, Route, Link, useParams, useLocation } from 'react-router-dom';
import { useState, useEffect } from 'react';
import QueueList from './components/QueueList';
import QueueDetail from './components/QueueDetail';
import QueueSettings from './components/QueueSettings';
import SendMessageForm from './components/SendMessageForm';
import DLQManager from './components/DLQManager';
import ConsumerGroupMonitor from './components/ConsumerGroupMonitor';
import MetricsDashboard from './components/MetricsDashboard';
import CreateQueueForm from './components/CreateQueueForm';
import ClusterTopology from './components/ClusterTopology';
import ReplicationStatus from './components/ReplicationStatus';
import './App.css';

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

function Settings() {
  return (
    <div>
      <h1>Settings</h1>
      <p>Configuration settings</p>
    </div>
  );
}

interface ServiceStatus {
  status: 'healthy' | 'unhealthy' | 'unknown';
  lastChecked: Date;
}

function Header() {
  const [serviceStatus, setServiceStatus] = useState<ServiceStatus>({
    status: 'unknown',
    lastChecked: new Date(),
  });
  const [theme, setTheme] = useState<'light' | 'dark'>(() => {
    const saved = localStorage.getItem('theme');
    if (saved === 'light' || saved === 'dark') return saved;
    return window.matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light';
  });

  useEffect(() => {
    const checkHealth = async () => {
      try {
        const response = await fetch('/health');
        if (response.ok) {
          setServiceStatus({ status: 'healthy', lastChecked: new Date() });
        } else {
          setServiceStatus({ status: 'unhealthy', lastChecked: new Date() });
        }
      } catch (error) {
        setServiceStatus({ status: 'unhealthy', lastChecked: new Date() });
      }
    };

    checkHealth();
    const interval = setInterval(checkHealth, 10000);

    return () => clearInterval(interval);
  }, []);

  useEffect(() => {
    document.documentElement.setAttribute('data-theme', theme);
    localStorage.setItem('theme', theme);
  }, [theme]);

  const toggleTheme = () => {
    setTheme((prev) => (prev === 'light' ? 'dark' : 'light'));
  };

  const statusClass = `status-indicator status-${serviceStatus.status}`;

  return (
    <header className="app-header">
      <h1>Message Queue Admin</h1>
      <div className="header-controls">
        <button onClick={toggleTheme} className="theme-toggle" aria-label="Toggle theme">
          {theme === 'light' ? '🌙' : '☀️'}
        </button>
        <div className={statusClass}>
          <span className="status-dot"></span>
          {serviceStatus.status === 'healthy' && 'Service Online'}
          {serviceStatus.status === 'unhealthy' && 'Service Offline'}
          {serviceStatus.status === 'unknown' && 'Checking...'}
        </div>
      </div>
    </header>
  );
}

interface Breadcrumb {
  label: string;
  path?: string;
}

function Breadcrumbs() {
  const location = useLocation();
  const params = useParams<{ queueName?: string }>();

  const getBreadcrumbs = (): Breadcrumb[] => {
    const path = location.pathname;

    if (path === '/') {
      return [{ label: 'Dashboard' }];
    }

    if (path === '/queues') {
      return [{ label: 'Dashboard', path: '/' }, { label: 'Queues' }];
    }

    if (path === '/queues/create') {
      return [
        { label: 'Dashboard', path: '/' },
        { label: 'Queues', path: '/queues' },
        { label: 'Create Queue' },
      ];
    }

    if (params.queueName) {
      if (path.includes('/settings')) {
        return [
          { label: 'Dashboard', path: '/' },
          { label: 'Queues', path: '/queues' },
          { label: params.queueName, path: `/queues/${params.queueName}` },
          { label: 'Settings' },
        ];
      }
      return [
        { label: 'Dashboard', path: '/' },
        { label: 'Queues', path: '/queues' },
        { label: params.queueName },
      ];
    }

    if (path === '/dlq') {
      return [{ label: 'Dashboard', path: '/' }, { label: 'DLQ Manager' }];
    }

    if (path === '/consumers') {
      return [{ label: 'Dashboard', path: '/' }, { label: 'Consumer Groups' }];
    }

    if (path === '/metrics') {
      return [{ label: 'Dashboard', path: '/' }, { label: 'Metrics' }];
    }

    if (path === '/cluster') {
      return [{ label: 'Dashboard', path: '/' }, { label: 'Cluster Topology' }];
    }

    if (path === '/replication') {
      return [{ label: 'Dashboard', path: '/' }, { label: 'Replication Status' }];
    }

    if (path === '/messages') {
      return [{ label: 'Dashboard', path: '/' }, { label: 'Messages' }];
    }

    if (path === '/send-message') {
      return [{ label: 'Dashboard', path: '/' }, { label: 'Send Message' }];
    }

    if (path === '/settings') {
      return [{ label: 'Dashboard', path: '/' }, { label: 'Settings' }];
    }

    return [{ label: 'Dashboard', path: '/' }];
  };

  const breadcrumbs = getBreadcrumbs();

  return (
    <nav className="breadcrumbs">
      {breadcrumbs.map((crumb, index) => (
        <span key={index} className="breadcrumb-item">
          {crumb.path ? (
            <Link to={crumb.path}>{crumb.label}</Link>
          ) : (
            <span>{crumb.label}</span>
          )}
          {index < breadcrumbs.length - 1 && <span className="breadcrumb-separator">/</span>}
        </span>
      ))}
    </nav>
  );
}

function AppContent() {
  const [sidebarOpen, setSidebarOpen] = useState(true);

  const toggleSidebar = () => {
    setSidebarOpen(!sidebarOpen);
  };

  return (
    <div className="app">
      <button className="sidebar-toggle" onClick={toggleSidebar} aria-label="Toggle sidebar">
        ☰
      </button>
      <nav className={`sidebar ${sidebarOpen ? 'open' : 'closed'}`}>
        <h2>Message Queue</h2>
        <ul>
          <li><Link to="/">Dashboard</Link></li>
          <li><Link to="/queues">Queues</Link></li>
          <li><Link to="/send-message">Send Message</Link></li>
          <li><Link to="/dlq">DLQ</Link></li>
          <li><Link to="/consumers">Consumers</Link></li>
          <li><Link to="/metrics">Metrics</Link></li>
          <li><Link to="/cluster">Cluster</Link></li>
          <li><Link to="/replication">Replication</Link></li>
          <li><Link to="/settings">Settings</Link></li>
        </ul>
      </nav>
      <div className="main-container">
        <Header />
        <Breadcrumbs />
        <main className="content">
          <Routes>
            <Route path="/" element={<Dashboard />} />
            <Route path="/queues" element={<QueueList />} />
            <Route path="/queues/create" element={<CreateQueueForm />} />
            <Route path="/queues/:queueName" element={<QueueDetail />} />
            <Route path="/queues/:queueName/settings" element={<QueueSettings />} />
            <Route path="/send-message" element={<SendMessageForm />} />
            <Route path="/dlq" element={<DLQManager />} />
            <Route path="/consumers" element={<ConsumerGroupMonitor />} />
            <Route path="/metrics" element={<MetricsDashboard />} />
            <Route path="/cluster" element={<ClusterTopology />} />
            <Route path="/replication" element={<ReplicationStatus />} />
            <Route path="/messages" element={<Messages />} />
            <Route path="/settings" element={<Settings />} />
          </Routes>
        </main>
      </div>
    </div>
  );
}

function App() {
  return (
    <BrowserRouter>
      <AppContent />
    </BrowserRouter>
  );
}

export default App;
