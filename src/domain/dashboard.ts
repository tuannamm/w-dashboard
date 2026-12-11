export type Row = Record<string, any>;
export interface DashboardEvent {
  id: string;
  type: string;
  action: string;
  occurredAt: string;
  data: Row;
  activity?: { target: Row; scope?: Row };
}
export function validDashboardEvent(event: DashboardEvent): boolean {
  const row = event.data;
  const text = (value: unknown) =>
    typeof value === 'string' && value.length > 0 && value.length <= 500;
  const integer = (value: unknown) =>
    Number.isSafeInteger(value) && Number(value) >= 0;
  if (
    !row ||
    typeof row !== 'object' ||
    Array.isArray(row) ||
    !text(event.id) ||
    !Number.isFinite(Date.parse(event.occurredAt))
  )
    return false;
  if (event.type === 'user')
    return (
      text(row.userId) &&
      (event.action === 'profile_updated' ||
        ['active', 'disabled'].includes(row.status))
    );
  if (event.type === 'approval_request')
    return (
      text(row.requestId ?? row.id) &&
      text(row.subject?.type) &&
      text(row.subject?.id)
    );
  if (event.type === 'project_type' || event.type === 'task_type')
    return (
      text(row.typeId) &&
      text(row.name) &&
      text(row.color) &&
      integer(row.entityVersion)
    );
  if (!text(row.projectId)) return false;
  if (row.typeId != null && !text(row.typeId)) return false;
  if (event.type === 'project' && event.action === 'budget_changed')
    return (
      integer(row.budgetSeq) &&
      integer(row.consumedMinutes) &&
      integer(row.reservedMinutes) &&
      (row.budgetMinutes === null || integer(row.budgetMinutes))
    );
  if (
    event.type === 'task' &&
    ['completed', 'review_requested'].includes(event.action) &&
    row.entityVersion === undefined
  )
    return text(row.taskId);
  if (!integer(row.entityVersion)) return false;
  if (event.type === 'project') return true;
  if (event.type === 'task')
    return (
      text(row.taskId) &&
      TASK_STATUSES.includes(row.to ?? row.status) &&
      (row.assigneeId === null || text(row.assigneeId))
    );
  if (event.type === 'timesheet')
    return (
      text(row.timesheetId) &&
      /^\d{4}-\d{2}-\d{2}$/.test(row.weekStart) &&
      ['draft', 'submitted', 'approved', 'rejected'].includes(
        row.status ?? event.action,
      )
    );
  if (event.type === 'time_entry')
    return (
      text(row.entryId) &&
      text(row.taskId) &&
      text(row.userId) &&
      /^\d{4}-\d{2}-\d{2}$/.test(row.workDate) &&
      /^\d{4}-\d{2}-\d{2}$/.test(row.weekStart) &&
      integer(row.minutes) &&
      (row.approvedMinutes == null || integer(row.approvedMinutes))
    );
  return false;
}
export const TASK_STATUSES = [
  'todo',
  'in_progress',
  'in_review',
  'done',
] as const;
export const emptyTasks = () => ({
  todo: 0,
  in_progress: 0,
  in_review: 0,
  done: 0,
});
export const dateOnly = (date: Date) => date.toISOString().slice(0, 10);
export function localDate(now: Date, timeZone: string): string {
  return new Intl.DateTimeFormat('en-CA', {
    timeZone,
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
  }).format(now);
}
export function localMidnight(day: string, timeZone: string): string {
  let instant = Date.parse(`${day}T00:00:00.000Z`);
  const format = new Intl.DateTimeFormat('en-CA', {
    timeZone,
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hourCycle: 'h23',
  });
  for (let i = 0; i < 2; i++) {
    const parts = Object.fromEntries(
      format
        .formatToParts(new Date(instant))
        .map((part) => [part.type, part.value]),
    );
    const represented = Date.parse(
      `${parts.year}-${parts.month}-${parts.day}T${parts.hour}:${parts.minute}:${parts.second}.000Z`,
    );
    instant += Date.parse(`${day}T00:00:00.000Z`) - represented;
  }
  return new Date(instant).toISOString();
}
export function weekStart(now: Date, timeZone = 'UTC'): string {
  const day = new Date(`${localDate(now, timeZone)}T00:00:00.000Z`);
  day.setUTCDate(day.getUTCDate() - ((day.getUTCDay() + 6) % 7));
  return dateOnly(day);
}
export function addDays(day: string, count: number): string {
  const date = new Date(`${day}T00:00:00.000Z`);
  date.setUTCDate(date.getUTCDate() + count);
  return dateOnly(date);
}
export function trend(rows: Row[], now: Date, timeZone = 'UTC'): Row[] {
  const current = weekStart(now, timeZone);
  return Array.from({ length: 12 }, (_, index) => {
    const start = addDays(current, (index - 11) * 7);
    const row = rows.find((item) => item.weekStart === start);
    return {
      weekStart: start,
      loggedMinutes: row?.loggedMinutes ?? 0,
      approvedMinutes: row?.approvedMinutes ?? 0,
    };
  });
}

export class ProjectDashboard {
  constructor(readonly state: Row) {}

  budget(warnRatio: number): Row {
    const budgetMinutes = this.state.budgetMinutes ?? null;
    const consumedMinutes = this.state.consumedMinutes ?? 0;
    const reservedMinutes = this.state.reservedMinutes ?? 0;
    const used = consumedMinutes + reservedMinutes;
    const usageRatio =
      budgetMinutes === null
        ? null
        : budgetMinutes === 0
          ? used > 0
            ? Number.MAX_SAFE_INTEGER
            : 0
          : used / budgetMinutes;
    return {
      budgetMinutes,
      consumedMinutes,
      reservedMinutes,
      remainingMinutes: budgetMinutes === null ? null : budgetMinutes - used,
      usageRatio,
      level:
        usageRatio === null
          ? 'none'
          : usageRatio > 1
            ? 'over'
            : usageRatio >= warnRatio
              ? 'warn'
              : 'ok',
    };
  }

  card(counts: Row, sheets: Row[], pending: number, warnRatio: number): Row {
    const reasons: string[] = [];
    if (
      Object.values(counts).reduce(
        (sum: number, value) => sum + Number(value),
        0,
      ) === 0
    )
      reasons.push('NO_TASKS');
    if (TASK_STATUSES.some((status) => status !== 'done' && counts[status] > 0))
      reasons.push('TASK_NOT_DONE');
    if (sheets.some((sheet) => sheet.hasEntries && sheet.status !== 'approved'))
      reasons.push('WEEK_NOT_APPROVED');
    if (pending > 0) reasons.push('APPROVAL_PENDING');
    return {
      projectId: this.state.projectId,
      projectName: this.state.projectName,
      key: this.state.key,
      status: this.state.status,
      taskCounts: counts,
      budget: this.budget(warnRatio),
      weeksNeedingAction: sheets
        .filter(
          (sheet) =>
            sheet.hasEntries && ['draft', 'rejected'].includes(sheet.status),
        )
        .map(({ weekStart, status }) => ({ weekStart, status })),
      submitReady: reasons.length === 0,
      readinessReasons: reasons,
    };
  }
}

// A full entity row is the convergence boundary shared by events and snapshots.
export class VersionedRow {
  static merge(previous: Row | null, incoming: Row): Row | null {
    if (
      previous &&
      Number(previous.entityVersion ?? -1) >= Number(incoming.entityVersion)
    )
      return null;
    return { ...previous, ...incoming };
  }
}
