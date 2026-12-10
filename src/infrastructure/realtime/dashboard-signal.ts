import { Logger } from '@nestjs/common';
import type {
  DashboardSignal,
  SnapshotRpc,
} from '../../application/ports/dashboard.port';
import type { DashboardConfig } from '../../bootstrap/config';
import type { DashboardEvent, Row } from '../../domain/dashboard';

export class CentrifugoDashboardSignal implements DashboardSignal {
  private readonly pending = new Map<string, Set<string>>();
  private readonly timers = new Map<string, ReturnType<typeof setTimeout>>();
  private readonly logger = new Logger(CentrifugoDashboardSignal.name);
  private closed = false;
  private readonly permissionLoading = new Map<string, Promise<string[]>>();
  private readonly permissionCache = new Map<
    string,
    { until: number; users: string[] }
  >();
  constructor(
    private readonly config: DashboardConfig,
    private readonly rpc: SnapshotRpc,
  ) {}

  changed(event: DashboardEvent, project?: Row): void {
    // This starts only after commit; neither authorization nor HTTP is awaited by the consumer.
    void this.resolve(event, project).catch(() =>
      this.logger.warn('Dashboard realtime recipient expansion failed'),
    );
  }
  private queue(userId: unknown, scopes: string[]): void {
    if (this.closed) return;
    if (typeof userId !== 'string' || !/^[a-zA-Z0-9_.:-]{1,200}$/.test(userId))
      return;
    const pending = this.pending.get(userId) ?? new Set<string>();
    for (const scope of scopes) pending.add(scope);
    this.pending.set(userId, pending);
    if (this.timers.has(userId)) return;
    const timer = setTimeout(() => {
      void this.publish(userId);
    }, this.config.debounceMs);
    timer.unref();
    this.timers.set(userId, timer);
  }
  private async recipients(permission: string): Promise<string[]> {
    const cached = this.permissionCache.get(permission);
    if (cached && cached.until > Date.now()) return cached.users;
    const pending = this.permissionLoading.get(permission);
    if (pending) return pending;
    const loading = this.expandRecipients(permission).finally(() =>
      this.permissionLoading.delete(permission),
    );
    this.permissionLoading.set(permission, loading);
    return loading;
  }
  private async expandRecipients(permission: string): Promise<string[]> {
    const cached = this.permissionCache.get(permission);
    if (cached && cached.until > Date.now()) return cached.users;
    const users = new Set<string>();
    const cursors = new Set<string>();
    let cursor: string | undefined;
    do {
      const result = await this.rpc.send(
        this.config.authorizationService,
        this.config.permissionPattern,
        { permission, limit: 500, ...(cursor ? { cursor } : {}) },
      );
      if (!Array.isArray(result.userIds))
        throw new Error('Invalid permission recipients');
      for (const id of result.userIds)
        if (typeof id === 'string') users.add(id);
      cursor = result.nextCursor ?? undefined;
      if (cursor && cursors.has(cursor))
        throw new Error('Repeated permission cursor');
      if (cursor) cursors.add(cursor);
      if (users.size > 100000 || cursors.size > 1000)
        throw new Error('Permission expansion limit');
    } while (cursor);
    const result = [...users];
    this.permissionCache.set(permission, {
      until: Date.now() + 60000,
      users: result,
    });
    return result;
  }
  private async resolve(event: DashboardEvent, project?: Row): Promise<void> {
    const data = event.data;
    for (const userId of [
      data.userId,
      data.assigneeId,
      data.previousAssigneeId,
      data.previous?.userId,
    ])
      this.queue(userId, ['me']);
    if (project) {
      for (const manager of [project.managerId, data.previousManagerId])
        this.queue(manager, ['projects', `project:${data.projectId}`]);
      if (event.type === 'timesheet')
        for (const member of project.memberIds ?? [])
          this.queue(member, ['me']);
    }
    const permissions =
      event.type === 'user'
        ? ['users:read']
        : ['approvals:decide', 'timesheets:read-all'];
    if (event.type !== 'user' && event.activity) permissions.push('users:read');
    const resolved = await Promise.allSettled(
      permissions.map((permission) => this.recipients(permission)),
    );
    for (const [index, result] of resolved.entries())
      if (result.status === 'fulfilled')
        for (const userId of result.value)
          this.queue(userId, [
            permissions[index] === 'users:read' ? 'admin' : 'company',
          ]);
  }
  private async publish(userId: string): Promise<void> {
    const scopes = [...(this.pending.get(userId) ?? [])];
    this.pending.delete(userId);
    this.timers.delete(userId);
    if (!this.config.centrifugoApiUrl || !this.config.centrifugoApiKey) return;
    try {
      const base = this.config.centrifugoApiUrl
        .replace(/\/+$/, '')
        .replace(/\/api$/, '');
      const response = await fetch(`${base}/api/publish`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'x-api-key': this.config.centrifugoApiKey,
        },
        body: JSON.stringify({
          channel: `${this.config.channelPrefix}${userId}`,
          data: { kind: 'dashboard.changed', scopes },
        }),
        signal: AbortSignal.timeout(2000),
      });
      if (!response.ok || ((await response.json()) as Row).error)
        this.logger.warn('Dashboard Centrifugo publish failed');
    } catch {
      this.logger.warn('Dashboard Centrifugo publish failed');
    }
  }
  onModuleDestroy(): void {
    this.closed = true;
    for (const timer of this.timers.values()) clearTimeout(timer);
    this.timers.clear();
    this.pending.clear();
  }
}
