import { cronMatches, parseCron } from './reconcile-schedule';
describe('reconciliation schedule', () => {
  it('matches 02:00 in the configured timezone', () => {
    expect(
      cronMatches(
        '0 2 * * *',
        new Date('2026-12-09T19:00:00Z'),
        'Asia/Ho_Chi_Minh',
      ),
    ).toBe(true);
    expect(
      cronMatches(
        '0 2 * * *',
        new Date('2026-12-09T20:00:00Z'),
        'Asia/Ho_Chi_Minh',
      ),
    ).toBe(false);
  });
  it('supports ranges, steps, lists and cron day-of-month/day-of-week semantics', () => {
    expect(
      cronMatches('*/15 1-3 * * 1-5', new Date('2026-12-10T02:30:00Z'), 'UTC'),
    ).toBe(true);
    expect(
      cronMatches('0,30 2 1 * 4', new Date('2026-12-10T02:30:00Z'), 'UTC'),
    ).toBe(true);
    for (const cron of ['60 2 * * *', '*/0 * * * *', '2 2 * *', '0 2 32 * *'])
      expect(() => parseCron(cron)).toThrow();
  });
});
