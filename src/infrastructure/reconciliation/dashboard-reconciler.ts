import { Logger } from '@nestjs/common';
import type {
  DashboardStore,
  SnapshotRpc,
} from '../../application/ports/dashboard.port';
import type { DashboardConfig } from '../../bootstrap/config';
import { cronMatches } from '../../domain/reconcile-schedule';

export class DashboardReconciler {
  private readonly logger = new Logger(DashboardReconciler.name);
  private timer?: ReturnType<typeof setInterval>;
  private running = false;
  private closed = false;
  private failures = 0;
  private retry?: ReturnType<typeof setTimeout>;
  private lastMinute?: string;
  constructor(
    private readonly store: DashboardStore,
    private readonly rpc: SnapshotRpc,
    private readonly config: DashboardConfig,
  ) {}
  onApplicationBootstrap(): void {
    if (!this.config.reconcileEnabled) return;
    void this.run({ onlyUninitialized: true });
    this.timer = setInterval(() => {
      void this.tick();
    }, 30000);
    this.timer.unref();
  }
  private async tick(): Promise<void> {
    const now = new Date();
    const minute = String(Math.floor(now.getTime() / 60000));
    if (
      cronMatches(this.config.reconcileCron, now, this.config.timeZone) &&
      this.lastMinute !== minute
    ) {
      this.lastMinute = minute;
      await this.run({ scheduleKey: minute });
    }
  }
  private async run(options: {
    onlyUninitialized?: boolean;
    scheduleKey?: string;
  }): Promise<void> {
    if (this.running || this.closed) return;
    this.running = true;
    try {
      if (
        !options.onlyUninitialized ||
        (await this.store.needsReconciliation())
      )
        await this.store.reconcile(this.rpc, options);
      if (options.onlyUninitialized && (await this.store.needsReconciliation()))
        throw new Error('Initial reconciliation is still pending');
      this.failures = 0;
      if (this.retry) clearTimeout(this.retry);
      this.retry = undefined;
    } catch (error) {
      this.logger.warn(
        `Dashboard reconciliation failed: ${error instanceof Error ? error.message : 'unknown error'}`,
      );
      const delay = Math.min(60000, 1000 * 2 ** Math.min(this.failures++, 6));
      if (!this.closed) {
        this.retry = setTimeout(() => {
          this.retry = undefined;
          void this.run(options);
        }, delay);
        this.retry.unref();
      }
    } finally {
      this.running = false;
    }
  }
  onModuleDestroy(): void {
    this.closed = true;
    if (this.retry) clearTimeout(this.retry);
    if (this.timer) clearInterval(this.timer);
  }
}
