import { localDate } from './dashboard';

export function parseCron(expression: string): ReadonlySet<number>[] {
  const parts = expression.trim().split(/\s+/);
  const bounds = [
    [0, 59],
    [0, 23],
    [1, 31],
    [1, 12],
    [0, 7],
  ];
  if (parts.length !== 5)
    throw new Error(
      'DASHBOARD_RECONCILE_CRON must contain five numeric cron fields',
    );
  return parts.map((part, index) => {
    const [min, max] = bounds[index];
    const values = new Set<number>();
    for (const item of part.split(',')) {
      const match = /^(\*|\d+(?:-\d+)?)(?:\/(\d+))?$/.exec(item);
      if (!match) throw new Error('Invalid DASHBOARD_RECONCILE_CRON field');
      const step = Number(match[2] ?? 1);
      const range =
        match[1] === '*' ? [min, max] : match[1].split('-').map(Number);
      const end = range[1] ?? (match[2] ? max : range[0]);
      if (
        step < 1 ||
        step > max + 1 ||
        range[0] < min ||
        end > max ||
        range[0] > end
      )
        throw new Error('DASHBOARD_RECONCILE_CRON field is out of range');
      for (let value = range[0]; value <= end; value += step)
        values.add(index === 4 && value === 7 ? 0 : value);
    }
    return values;
  });
}

export function cronMatches(
  expression: string,
  now: Date,
  timeZone: string,
): boolean {
  const fields = parseCron(expression);
  const day = localDate(now, timeZone);
  const [year, month, date] = day.split('-').map(Number);
  const parts = Object.fromEntries(
    new Intl.DateTimeFormat('en', {
      timeZone,
      hour: 'numeric',
      minute: 'numeric',
      hourCycle: 'h23',
    })
      .formatToParts(now)
      .map((part) => [part.type, part.value]),
  );
  const dayMatches = fields[2].has(date);
  const weekMatches = fields[4].has(
    new Date(Date.UTC(year, month - 1, date)).getUTCDay(),
  );
  const raw = expression.trim().split(/\s+/);
  const calendarMatches =
    raw[2] !== '*' && raw[4] !== '*'
      ? dayMatches || weekMatches
      : dayMatches && weekMatches;
  return (
    fields[0].has(Number(parts.minute)) &&
    fields[1].has(Number(parts.hour)) &&
    fields[3].has(month) &&
    calendarMatches
  );
}
