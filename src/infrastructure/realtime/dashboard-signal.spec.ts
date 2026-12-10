import { CentrifugoDashboardSignal } from './dashboard-signal';
import { resolveDashboardConfig } from '../../bootstrap/config';
import type { DashboardEvent } from '../../domain/dashboard';

describe('dashboard realtime', () => {
  const config = resolveDashboardConfig({
    CENTRIFUGO_API_URL: 'http://centrifugo/api',
    CENTRIFUGO_API_KEY: 'test-key',
    DASHBOARD_REALTIME_DEBOUNCE_MS: '2000',
  });
  beforeEach(() => {
    jest.useFakeTimers();
  });
  afterEach(() => {
    jest.useRealTimers();
    jest.restoreAllMocks();
  });
  it('debounces per user, merges scopes and expands both SM permissions', async () => {
    const fetcher = jest.spyOn(globalThis, 'fetch').mockResolvedValue({
      ok: true,
      json: async () => ({ result: {} }),
    } as Response);
    const rpc = {
      send: jest.fn(async () => ({ userIds: ['sm'], nextCursor: null })),
    };
    const signal = new CentrifugoDashboardSignal(config, rpc);
    const event: DashboardEvent = {
      id: 'e',
      type: 'task',
      action: 'assigned',
      occurredAt: '2026-12-10T00:00:00Z',
      data: { projectId: 'p', assigneeId: 'u' },
    };
    signal.changed(event, { managerId: 'u' });
    signal.changed(event, { managerId: 'u' });
    await jest.advanceTimersByTimeAsync(1999);
    expect(fetcher).not.toHaveBeenCalled();
    await jest.advanceTimersByTimeAsync(1);
    const payloads = fetcher.mock.calls.map((call) =>
      JSON.parse(call[1]!.body as string),
    );
    expect(payloads.filter((body) => body.channel === '#u')).toHaveLength(1);
    expect(payloads.find((body) => body.channel === '#u').data).toEqual({
      kind: 'dashboard.changed',
      scopes: ['me', 'projects', 'project:p'],
    });
    expect(payloads.find((body) => body.channel === '#sm').data.scopes).toEqual(
      ['company'],
    );
    expect(rpc.send.mock.calls).toHaveLength(2);
    signal.onModuleDestroy();
  });
  it('keeps authorization and HTTP failures outside the consumer result', async () => {
    jest.spyOn(globalThis, 'fetch').mockRejectedValue(new Error('offline'));
    const signal = new CentrifugoDashboardSignal(config, {
      send: async () => {
        throw new Error('unavailable');
      },
    });
    expect(() =>
      signal.changed({
        id: 'e',
        type: 'user',
        action: 'created',
        occurredAt: '2026-12-10T00:00:00Z',
        data: { userId: 'u' },
      }),
    ).not.toThrow();
    await jest.advanceTimersByTimeAsync(2000);
    signal.onModuleDestroy();
  });
  it('cancels pending publishes at shutdown', async () => {
    const fetcher = jest.spyOn(globalThis, 'fetch');
    const signal = new CentrifugoDashboardSignal(config, {
      send: async () => ({ userIds: [], nextCursor: null }),
    });
    signal.changed({
      id: 'e',
      type: 'task',
      action: 'created',
      occurredAt: '2026-12-10T00:00:00Z',
      data: { assigneeId: 'u' },
    });
    signal.onModuleDestroy();
    await jest.advanceTimersByTimeAsync(2000);
    expect(fetcher).not.toHaveBeenCalled();
  });
});
