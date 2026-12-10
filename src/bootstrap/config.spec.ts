import { resolveDashboardConfig } from './config';
describe('dashboard configuration', () => {
  it('defaults to local 02:00, an 80% warning threshold and a two-second debounce', () => {
    expect(resolveDashboardConfig({})).toMatchObject({
      reconcileCron: '0 2 * * *',
      warnRatio: 0.8,
      debounceMs: 2000,
      timeZone: 'Asia/Ho_Chi_Minh',
      mongoSocketTimeoutMs: 600000,
    });
  });
  it('rejects invalid thresholds, timezone, empty collections and invalid cron', () => {
    for (const env of [
      { DASHBOARD_BUDGET_WARN_RATIO: '2' },
      { DASHBOARD_TIMEZONE: 'not/a/zone' },
      { DASHBOARD_ROWS_COLLECTION: '' },
      { DASHBOARD_RECONCILE_CRON: '70 2 * * *' },
      { DASHBOARD_MONGODB_SOCKET_TIMEOUT_MS: '2' },
      { DASHBOARD_MONGODB_SOCKET_TIMEOUT_MS: '1000.5' },
    ])
      expect(() => resolveDashboardConfig(env)).toThrow();
  });
});
