// Audit logging for admin operations

export interface AuditEntry {
  timestamp: string;
  client_id: string;
  operation: string;
  target_resource: string;
  old_value?: unknown;
  new_value?: unknown;
}

export interface AuditLogOptions {
  maxEntries?: number;
}

export class AuditLog {
  private entries: AuditEntry[] = [];
  private readonly maxEntries: number;

  constructor(options: AuditLogOptions = {}) {
    this.maxEntries = options.maxEntries ?? 10000;
  }

  log(entry: Omit<AuditEntry, 'timestamp'>): void {
    const fullEntry: AuditEntry = {
      ...entry,
      timestamp: new Date().toISOString(),
    };

    this.entries.push(fullEntry);

    // Keep only most recent entries
    if (this.entries.length > this.maxEntries) {
      this.entries = this.entries.slice(-this.maxEntries);
    }
  }

  getEntries(limit: number = 100, offset: number = 0): AuditEntry[] {
    return this.entries.slice(Math.max(0, this.entries.length - offset - limit), this.entries.length - offset).reverse();
  }

  getCount(): number {
    return this.entries.length;
  }

  clear(): void {
    this.entries = [];
  }
}

// Singleton instance
export const auditLog = new AuditLog();
