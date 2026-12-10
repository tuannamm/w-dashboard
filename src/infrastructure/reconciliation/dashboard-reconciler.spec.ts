import { DashboardReconciler } from './dashboard-reconciler';
import { resolveDashboardConfig } from '../../bootstrap/config';
import type { DashboardStore } from '../../application/ports/dashboard.port';

describe('dashboard reconciliation scheduling', () => {
  beforeEach(() => {
    jest.useFakeTimers();
    jest.setSystemTime(new Date('2026-12-10T10:00:00Z'));
  });
  afterEach(() => {
    jest.useRealTimers();
  });
  const setup = (needed = true) => {
    const store = {
      needsReconciliation: jest.fn(async () => needed),
      reconcile: jest.fn(async () => {
        needed = false;
      }),
    };
    const reconciler = new DashboardReconciler(
      store as unknown as DashboardStore,
      { send: jest.fn() },
      resolveDashboardConfig({}),
    );
    return { store, reconciler };
  };
  it('runs startup reconciliation when no successful reconciliation exists, regardless of project rows', async () => {
    const { store, reconciler } = setup();
    reconciler.onApplicationBootstrap();
    await jest.advanceTimersByTimeAsync(0);
    expect(store.reconcile).toHaveBeenCalledWith(expect.anything(), {
      onlyUninitialized: true,
    });
    reconciler.onModuleDestroy();
  });
  it('skips completed startup and triggers the configured cron once per minute', async () => {
    const { store, reconciler } = setup(false);
    jest.setSystemTime(new Date('2026-12-09T18:59:30Z'));
    reconciler.onApplicationBootstrap();
    await jest.advanceTimersByTimeAsync(0);
    expect(store.reconcile).not.toHaveBeenCalled();
    await jest.advanceTimersByTimeAsync(60000);
    expect(store.reconcile).toHaveBeenCalledTimes(1);
    expect(store.reconcile).toHaveBeenCalledWith(expect.anything(), {
      scheduleKey: expect.any(String),
    });
    reconciler.onModuleDestroy();
  });
  it('retries failures with backoff and cancels timers on shutdown', async () => {
    const { store, reconciler } = setup();
    store.reconcile
      .mockRejectedValueOnce(new Error('source unavailable'))
      .mockRejectedValueOnce(new Error('still unavailable'));
    reconciler.onApplicationBootstrap();
    await jest.advanceTimersByTimeAsync(0);
    expect(store.reconcile).toHaveBeenCalledTimes(1);
    await jest.advanceTimersByTimeAsync(999);
    expect(store.reconcile).toHaveBeenCalledTimes(1);
    await jest.advanceTimersByTimeAsync(1);
    expect(store.reconcile).toHaveBeenCalledTimes(2);
    await jest.advanceTimersByTimeAsync(2000);
    expect(store.reconcile).toHaveBeenCalledTimes(3);
    reconciler.onModuleDestroy();
    await jest.advanceTimersByTimeAsync(120000);
    expect(store.reconcile).toHaveBeenCalledTimes(3);
  });
  it('does not start work when disabled', async () => {
    const { store } = setup();
    const reconciler = new DashboardReconciler(
      store as unknown as DashboardStore,
      { send: jest.fn() },
      resolveDashboardConfig({ DASHBOARD_RECONCILE_ENABLED: 'false' }),
    );
    reconciler.onApplicationBootstrap();
    await jest.advanceTimersByTimeAsync(60000);
    expect(store.needsReconciliation).not.toHaveBeenCalled();
    reconciler.onModuleDestroy();
  });

  it('keeps retrying uninitialized startup when a different reconciler owns the lease', async () => {
    const { store, reconciler } = setup();
    store.reconcile.mockResolvedValueOnce(undefined);
    reconciler.onApplicationBootstrap();
    await jest.advanceTimersByTimeAsync(0);
    expect(store.reconcile).toHaveBeenCalledTimes(1);
    await jest.advanceTimersByTimeAsync(1000);
    expect(store.reconcile).toHaveBeenCalledTimes(2);
    expect(await store.needsReconciliation()).toBe(false);
    reconciler.onModuleDestroy();
  });
});
