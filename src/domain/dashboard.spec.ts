import {
  validDashboardEvent,
  addDays,
  localDate,
  localMidnight,
  ProjectDashboard,
  trend,
  VersionedRow,
  weekStart,
} from './dashboard';

describe('dashboard policies', () => {
  it('uses the configured timezone at the ISO-week boundary', () => {
    const instant = new Date('2026-12-06T18:00:00.000Z');
    expect(localDate(instant, 'Asia/Ho_Chi_Minh')).toBe('2026-12-07');
    expect(weekStart(instant, 'Asia/Ho_Chi_Minh')).toBe('2026-12-07');
    expect(weekStart(instant, 'UTC')).toBe('2026-11-30');
    expect(localMidnight('2026-12-07', 'Asia/Ho_Chi_Minh')).toBe(
      '2026-12-06T17:00:00.000Z',
    );
  });
  it('handles budget boundaries, zero and unlimited budgets', () => {
    const budget = (budgetMinutes: number | null, consumedMinutes: number) =>
      new ProjectDashboard({
        budgetMinutes,
        consumedMinutes,
        reservedMinutes: 0,
      }).budget(0.8);
    expect(budget(null, 100).level).toBe('none');
    expect(budget(100, 79).level).toBe('ok');
    expect(budget(100, 80).level).toBe('warn');
    expect(budget(100, 100).level).toBe('warn');
    expect(budget(100, 101).level).toBe('over');
    expect(budget(0, 0).level).toBe('ok');
    expect(budget(0, 1).level).toBe('over');
  });
  it('returns the resource readiness reason codes', () => {
    const project = new ProjectDashboard({ projectId: 'p' });
    expect(
      project.card(
        { todo: 0, in_progress: 0, in_review: 0, done: 0 },
        [],
        0,
        0.8,
      ).readinessReasons,
    ).toEqual(['NO_TASKS']);
    expect(
      project.card(
        { todo: 1, in_progress: 0, in_review: 0, done: 0 },
        [{ hasEntries: true, status: 'draft', weekStart: '2026-12-07' }],
        1,
        0.8,
      ).readinessReasons,
    ).toEqual(['TASK_NOT_DONE', 'WEEK_NOT_APPROVED', 'APPROVAL_PENDING']);
    expect(
      project.card(
        { done: 1 },
        [{ hasEntries: true, status: 'approved' }],
        0,
        0.8,
      ).submitReady,
    ).toBe(true);
  });
  it('ignores duplicate and stale versions', () => {
    expect(
      VersionedRow.merge(
        { entityVersion: 3, minutes: 60 },
        { entityVersion: 2, minutes: 90 },
      ),
    ).toBeNull();
    expect(
      VersionedRow.merge({ entityVersion: 3 }, { entityVersion: 3 }),
    ).toBeNull();
    expect(
      VersionedRow.merge(
        { entityVersion: 3 },
        { entityVersion: 4, deleted: true },
      ),
    ).toMatchObject({ entityVersion: 4, deleted: true });
  });
  it('zero-fills twelve weeks in ascending order', () => {
    const now = new Date('2026-12-10T00:00:00Z');
    const points = trend(
      [{ weekStart: '2026-12-07', loggedMinutes: 60, approvedMinutes: 30 }],
      now,
    );
    expect(points).toHaveLength(12);
    expect(points[0].weekStart).toBe(addDays('2026-12-07', -77));
    expect(points.at(-1)).toEqual({
      weekStart: '2026-12-07',
      loggedMinutes: 60,
      approvedMinutes: 30,
    });
  });
});

it('validates type facts and rejects a non-string typeId', () => {
  const event = (type: string, data: Record<string, unknown>) => ({
    id: 'e',
    type,
    action: 'updated',
    occurredAt: '2026-01-01T00:00:00Z',
    data: { entityVersion: 1, ...data },
  });
  const catalog = { typeId: 'x', name: 'Bug', color: 'ok' };
  expect(validDashboardEvent(event('task_type', catalog))).toBe(true);
  expect(
    validDashboardEvent(event('project_type', { ...catalog, name: 1 })),
  ).toBe(false);
  expect(
    validDashboardEvent(event('project', { projectId: 'p', typeId: {} })),
  ).toBe(false);
});
