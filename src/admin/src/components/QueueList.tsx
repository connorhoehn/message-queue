import { useState, useEffect } from 'react';
import { useNavigate } from 'react-router-dom';
import { fetchQueues, fetchQueueAttributes, fetchQueueInspection } from '../api';
import type { Queue } from '../types';
import './QueueList.css';

type QueueType = 'all' | 'standard' | 'fifo';
type SortField = 'name' | 'depth' | 'created';
type SortDirection = 'asc' | 'desc';

interface FilterState {
  search: string;
  type: QueueType;
  sortField: SortField;
  sortDirection: SortDirection;
}

const loadFilterPreferences = (): FilterState => {
  try {
    const saved = localStorage.getItem('queueListFilters');
    return saved ? JSON.parse(saved) : {
      search: '',
      type: 'all',
      sortField: 'name',
      sortDirection: 'asc',
    };
  } catch {
    return {
      search: '',
      type: 'all',
      sortField: 'name',
      sortDirection: 'asc',
    };
  }
};

const saveFilterPreferences = (filters: FilterState) => {
  try {
    localStorage.setItem('queueListFilters', JSON.stringify(filters));
  } catch {
    // Ignore storage errors
  }
};

export default function QueueList() {
  const [queues, setQueues] = useState<Queue[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [filters, setFilters] = useState<FilterState>(loadFilterPreferences());
  const [searchInput, setSearchInput] = useState(filters.search);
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

  // Debounced search
  useEffect(() => {
    const timer = setTimeout(() => {
      if (searchInput !== filters.search) {
        const newFilters = { ...filters, search: searchInput };
        setFilters(newFilters);
        saveFilterPreferences(newFilters);
      }
    }, 300);
    return () => clearTimeout(timer);
  }, [searchInput]);

  // Save filter preferences on change
  useEffect(() => {
    saveFilterPreferences(filters);
  }, [filters.type, filters.sortField, filters.sortDirection]);

  const updateFilter = (updates: Partial<FilterState>) => {
    setFilters((prev) => ({ ...prev, ...updates }));
  };

  const filteredQueues = queues
    .filter((q) => {
      // Search filter
      if (filters.search && !q.name.toLowerCase().includes(filters.search.toLowerCase())) {
        return false;
      }
      // Type filter
      if (filters.type !== 'all' && q.type !== filters.type) {
        return false;
      }
      return true;
    })
    .sort((a, b) => {
      const dir = filters.sortDirection === 'asc' ? 1 : -1;
      switch (filters.sortField) {
        case 'name':
          return dir * a.name.localeCompare(b.name);
        case 'depth':
          return dir * (a.depth - b.depth);
        case 'created':
          return dir * (new Date(a.created_at).getTime() - new Date(b.created_at).getTime());
        default:
          return 0;
      }
    });

  if (loading) {
    return <div className="loading">Loading queues...</div>;
  }

  if (error) {
    return <div className="error">Error: {error}</div>;
  }

  const toggleSort = (field: SortField) => {
    if (filters.sortField === field) {
      updateFilter({ sortDirection: filters.sortDirection === 'asc' ? 'desc' : 'asc' });
    } else {
      updateFilter({ sortField: field, sortDirection: 'asc' });
    }
  };

  const getSortIcon = (field: SortField) => {
    if (filters.sortField !== field) return '⇅';
    return filters.sortDirection === 'asc' ? '↑' : '↓';
  };

  return (
    <div className="queue-list">
      <div className="queue-list-header">
        <h1>Queues</h1>
        <div className="header-actions">
          <input
            type="text"
            className="search-input"
            placeholder="Filter by name..."
            value={searchInput}
            onChange={(e) => setSearchInput(e.target.value)}
          />
          <button onClick={() => navigate('/queues/create')} className="btn-create">
            Create Queue
          </button>
        </div>
      </div>

      <div className="filter-controls">
        <div className="filter-group">
          <label>Type:</label>
          <button
            className={`filter-btn ${filters.type === 'all' ? 'active' : ''}`}
            onClick={() => updateFilter({ type: 'all' })}
          >
            All
          </button>
          <button
            className={`filter-btn ${filters.type === 'standard' ? 'active' : ''}`}
            onClick={() => updateFilter({ type: 'standard' })}
          >
            Standard
          </button>
          <button
            className={`filter-btn ${filters.type === 'fifo' ? 'active' : ''}`}
            onClick={() => updateFilter({ type: 'fifo' })}
          >
            FIFO
          </button>
        </div>
        <div className="result-count">
          Showing {filteredQueues.length} of {queues.length} queues
        </div>
      </div>

      {filteredQueues.length === 0 ? (
        <p className="no-queues">No queues found</p>
      ) : (
        <table className="queue-table">
          <thead>
            <tr>
              <th onClick={() => toggleSort('name')} className="sortable">
                Name {getSortIcon('name')}
              </th>
              <th>Type</th>
              <th onClick={() => toggleSort('depth')} className="sortable">
                Depth {getSortIcon('depth')}
              </th>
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
