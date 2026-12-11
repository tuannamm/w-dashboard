/* oxlint-disable unicorn/no-thenable -- MongoDB aggregation uses the literal operator field then. */
import type {
  Actor,
  DashboardReadPort,
  SnapshotRpc,
} from './ports/dashboard.port';
import { DashboardError } from './dashboard-error';
import type { DashboardConfig } from '../bootstrap/config';
import {
  addDays,
  localDate,
  localMidnight,
  ProjectDashboard,
  TASK_STATUSES,
  trend,
  weekStart,
  type Row,
} from '../domain/dashboard';

export class DashboardQueries {
  private activityCache?: { day: string; until: number; items: Row[] };
  private activityLoading?: Promise<Row[]>;
  private usersCache?: { until: number; value: Row };
  private usersLoading?: Promise<Row>;
  private usersRevision = 0;
  constructor(
    private readonly read: DashboardReadPort,
    private readonly config: DashboardConfig,
    private readonly rpc: SnapshotRpc,
  ) {}
  private async activity(now: Date): Promise<Row[]> {
    const day = localDate(now, this.config.timeZone);
    if (
      this.activityCache?.day === day &&
      this.activityCache.until > Date.now()
    )
      return this.activityCache.items;
    if (this.activityLoading) return this.activityLoading;
    this.activityLoading = (async () => {
      const result = await this.rpc.send(
        this.config.activityService,
        'activity.countByDay',
        {
          from: localMidnight(addDays(day, -29), this.config.timeZone),
          to: now.toISOString(),
          timeZone: this.config.timeZone,
          user: {
            sub: 'system:w-dashboard',
            iss: 'w-dashboard',
            permissions: [],
          },
        },
      );
      if (!Array.isArray(result.items))
        throw new Error('Invalid activity count response');
      this.activityCache = {
        day,
        until: Date.now() + 60000,
        items: result.items,
      };
      return result.items;
    })();
    try {
      return await this.activityLoading;
    } finally {
      this.activityLoading = undefined;
    }
  }

  private async users(): Promise<Row> {
    const sharedRevision = await this.read.userRevision();
    if (sharedRevision !== this.usersRevision) {
      this.usersCache = undefined;
      this.usersRevision = sharedRevision;
    }
    if (this.usersCache && this.usersCache.until > Date.now())
      return this.usersCache.value;
    if (this.usersLoading) return this.usersLoading;
    const revision = this.usersRevision;
    this.usersLoading = (async () => {
      const result = await this.rpc.send(
        this.config.identityService,
        'identity.users.countByStatus',
        {
          user: {
            sub: 'system:w-dashboard',
            iss: 'w-dashboard',
            permissions: [],
          },
        },
      );
      if (
        !Number.isSafeInteger(result.active) ||
        !Number.isSafeInteger(result.disabled) ||
        result.active < 0 ||
        result.disabled < 0
      )
        throw new Error('Invalid user count response');
      const value = { active: result.active, disabled: result.disabled };
      if (revision === this.usersRevision)
        this.usersCache = { until: Date.now() + 60000, value };
      return value;
    })();
    try {
      return await this.usersLoading;
    } finally {
      this.usersLoading = undefined;
    }
  }

  async query(kind: string, actor: Actor, input: Row): Promise<Row> {
    if (!actor?.userId) throw new DashboardError('UNAUTHENTICATED', 401);
    const isSm =
      actor.permissions.has('approvals:decide') ||
      actor.permissions.has('timesheets:read-all');
    if (
      (kind === 'company' && !isSm) ||
      (kind === 'admin' && !actor.permissions.has('users:read'))
    )
      throw new DashboardError('FORBIDDEN', 403);
    const now = new Date();
    if (
      input.widgets !== undefined &&
      (typeof input.widgets !== 'string' || input.widgets.length > 500)
    )
      throw new DashboardError('VALIDATION_ERROR', 400);
    const wants = (key: string) =>
      input.widgets === undefined || input.widgets.split(',').includes(key);
    let activityError = false;
    const activity =
      kind === 'admin' &&
      (input.widgets === undefined ||
        String(input.widgets).split(',').includes('activityByDay'))
        ? await this.activity(now).catch((error) => {
            if (input.widgets !== undefined) throw error;
            activityError = true;
            return [];
          })
        : [];
    const users =
      kind === 'admin' &&
      (input.widgets === undefined ||
        String(input.widgets).split(',').includes('users'))
        ? await this.users()
        : {};
    if (kind === 'company' && wants('topProjects'))
      await this.read.prepareProjectRanking(
        weekStart(now, this.config.timeZone),
      );
    return this.read.withSnapshot(async (reader) => {
      const generation = reader.generation;
      const read = (kind: string, filter: Row = {}) =>
        reader.find(kind, filter);
      const counts = async (scope: string) => {
        const row = await reader.one('taskCounts', scope);
        return Object.fromEntries(
          TASK_STATUSES.map((status) => [status, row?.[status] ?? 0]),
        );
      };
      const weeks = async (scope: string) =>
        read('week', {
          scope,
          weekStart: {
            $gte: addDays(weekStart(now, this.config.timeZone), -77),
            $lte: weekStart(now, this.config.timeZone),
          },
        });
      const projectCard = async (project: Row) => {
        const sheets = await read('timesheet', {
          projectId: project.projectId,
        });
        const pending = await reader.count('approval', {
          projectId: project.projectId,
          status: 'pending',
        });
        return new ProjectDashboard(project).card(
          await counts(`p:${project.projectId}`),
          sheets,
          pending,
          this.config.warnRatio,
        );
      };
      // Counter rows joined with the type catalog; unclassified (null) sorts last.
      const byType = async (
        scope: 'p' | 't',
        typeKind: string,
        values: (row: Row) => Row,
      ) => {
        const rows = (await read('typeCount', { scope })).filter((row) =>
          Object.values(values(row)).some((value) => value > 0),
        );
        const types = await read(typeKind, {
          rowKey: { $in: rows.flatMap((row) => row.typeId ?? []) },
        });
        return rows
          .map((row) => {
            const type = types.find((item) => item.typeId === row.typeId);
            return {
              typeId: row.typeId as string | null,
              name: (type?.name ?? null) as string | null,
              color: (type?.color ?? null) as string | null,
              ...values(row),
            };
          })
          .sort(
            (a, b) =>
              Number(a.typeId === null) - Number(b.typeId === null) ||
              String(a.name).localeCompare(String(b.name)) ||
              String(a.typeId).localeCompare(String(b.typeId)),
          );
      };
      let result: Row;
      if (kind === 'me') {
        const days = wants('weekDays')
          ? await read('day', {
              userId: actor.userId,
              day: {
                $gte: weekStart(now, this.config.timeZone),
                $lte: addDays(weekStart(now, this.config.timeZone), 6),
              },
            })
          : [];
        const rejected = wants('rejectedTimesheets')
          ? await reader.aggregate([
              {
                $match: {
                  generation,
                  kind: 'project',
                  deleted: { $ne: true },
                  status: { $ne: 'archived' },
                  $or: [
                    { memberIds: actor.userId },
                    { managerId: actor.userId },
                  ],
                },
              },
              {
                $lookup: {
                  from: reader.collectionName,
                  let: { projectId: '$projectId' },
                  pipeline: [
                    {
                      $match: {
                        generation,
                        kind: 'timesheet',
                        status: 'rejected',
                        $expr: { $eq: ['$projectId', '$$projectId'] },
                      },
                    },
                    { $project: { _id: 0, timesheetId: 1, weekStart: 1 } },
                  ],
                  as: 'sheets',
                },
              },
              { $unwind: '$sheets' },
              {
                $project: {
                  _id: 0,
                  projectId: 1,
                  projectName: 1,
                  timesheetId: '$sheets.timesheetId',
                  weekStart: '$sheets.weekStart',
                },
              },
              { $sort: { weekStart: -1, projectId: 1 } },
            ])
          : [];
        result = {
          tasksByStatus: wants('tasksByStatus')
            ? await counts(`u:${actor.userId}`)
            : undefined,
          weekDays: Array.from({ length: 7 }, (_, i) => {
            const date = addDays(weekStart(now, this.config.timeZone), i);
            return {
              date,
              minutes: days.find((row) => row.day === date)?.minutes ?? 0,
            };
          }),
          rejectedTimesheets: rejected,
          trend: wants('trend')
            ? trend(await weeks(`u:${actor.userId}`), now, this.config.timeZone)
            : undefined,
        };
      } else if (kind === 'projects.list') {
        const limit = input.limit === undefined ? 20 : Number(input.limit);
        if (
          !Number.isSafeInteger(limit) ||
          limit < 1 ||
          limit > 500 ||
          (input.cursor !== undefined && typeof input.cursor !== 'string')
        )
          throw new DashboardError('VALIDATION_ERROR', 400);
        const filter: Row = {
          generation,
          kind: 'project',
          managerId: actor.userId,
          deleted: { $ne: true },
          status: { $ne: 'archived' },
        };
        let cursor: Row | undefined;
        if (input.cursor) {
          try {
            cursor = JSON.parse(
              Buffer.from(input.cursor, 'base64url').toString('utf8'),
            );
          } catch {
            throw new DashboardError('VALIDATION_ERROR', 400);
          }
          if (
            !cursor ||
            cursor.actor !== actor.userId ||
            !['next', 'prev'].includes(cursor.direction) ||
            typeof cursor.id !== 'string'
          )
            throw new DashboardError('VALIDATION_ERROR', 400);
          filter.projectId = {
            [cursor.direction === 'prev' ? '$lt' : '$gt']: cursor.id,
          };
        }
        const backwards = cursor?.direction === 'prev';
        let projects = await reader.find('project', filter, {
          sort: { projectId: backwards ? -1 : 1 },
          limit: limit + 1,
        });
        const more = projects.length > limit;
        projects = projects.slice(0, limit);
        if (backwards) projects.reverse();
        const projectIds = projects.map((project) => project.projectId);
        const taskRows = await read('taskCounts', {
          projectId: { $in: projectIds },
        });
        const sheetRows = await read('timesheet', {
          projectId: { $in: projectIds },
        });
        const approvals = await reader.aggregate([
          {
            $match: {
              generation,
              kind: 'approval',
              projectId: { $in: projectIds },
              status: 'pending',
            },
          },
          { $group: { _id: '$projectId', count: { $sum: 1 } } },
        ]);
        const items = projects.map((project) => {
          const tasks = taskRows.find(
            (row) => row.projectId === project.projectId,
          );
          const taskCounts = Object.fromEntries(
            TASK_STATUSES.map((status) => [status, tasks?.[status] ?? 0]),
          );
          return new ProjectDashboard(project).card(
            taskCounts,
            sheetRows.filter((row) => row.projectId === project.projectId),
            approvals.find((row) => row._id === project.projectId)?.count ?? 0,
            this.config.warnRatio,
          );
        });
        const hasNext = backwards ? Boolean(cursor) : more;
        const hasPrev = backwards ? more : Boolean(cursor);
        const encode = (id: string, direction: string) =>
          Buffer.from(
            JSON.stringify({ id, direction, actor: actor.userId }),
          ).toString('base64url');
        result = {
          items,
          pageInfo: {
            limit,
            hasNext,
            hasPrev,
            nextCursor:
              hasNext && items.length
                ? encode(items.at(-1)!.projectId, 'next')
                : null,
            prevCursor:
              hasPrev && items.length
                ? encode(items[0].projectId, 'prev')
                : null,
          },
        };
      } else if (kind === 'projects.get') {
        if (typeof input.projectId !== 'string' || !input.projectId)
          throw new DashboardError('VALIDATION_ERROR', 400);
        const project = await reader.one('project', input.projectId);
        if (
          !project ||
          project.deleted ||
          (!isSm && project.managerId !== actor.userId)
        )
          throw new DashboardError('PROJECT_NOT_FOUND', 404);
        result = {
          ...(await projectCard(project)),
          trend: trend(
            await weeks(`p:${input.projectId}`),
            now,
            this.config.timeZone,
          ),
        };
      } else if (kind === 'company') {
        result = {};
        if (wants('pendingApprovals')) {
          const age = { $subtract: [now, { $toDate: '$createdAt' }] };
          const [summary] = await reader.aggregate([
            { $match: { generation, kind: 'approval', status: 'pending' } },
            {
              $facet: {
                byType: [
                  { $group: { _id: '$subjectType', count: { $sum: 1 } } },
                  { $project: { _id: 0, type: '$_id', count: 1 } },
                  { $sort: { type: 1 } },
                ],
                byAge: [
                  {
                    $group: {
                      _id: {
                        $switch: {
                          branches: [
                            { case: { $lt: [age, 86400000] }, then: 'lt1d' },
                            {
                              case: { $lt: [age, 3 * 86400000] },
                              then: '1to3d',
                            },
                            {
                              case: { $lte: [age, 7 * 86400000] },
                              then: '3to7d',
                            },
                          ],
                          default: 'gt7d',
                        },
                      },
                      count: { $sum: 1 },
                    },
                  },
                ],
              },
            },
          ]);
          result.pendingApprovals = {
            byType: summary.byType,
            byAge: ['lt1d', '1to3d', '3to7d', 'gt7d'].map((bucket) => ({
              bucket,
              count:
                summary.byAge.find((row: Row) => row._id === bucket)?.count ??
                0,
            })),
            total: summary.byType.reduce(
              (total: number, row: Row) => total + row.count,
              0,
            ),
          };
        }
        if (wants('projectsByType'))
          result.projectsByType = await byType('p', 'projectType', (row) => ({
            count: row.count ?? 0,
          }));
        if (wants('tasksByType'))
          result.tasksByType = await byType('t', 'taskType', (row) =>
            Object.fromEntries(
              TASK_STATUSES.map((status) => [status, row[status] ?? 0]),
            ),
          );
        if (wants('budgetAlerts')) {
          const alerts = await reader.find(
            'project',
            {
              status: { $in: ['active', 'submitted'] },
              usageRatio: { $gte: this.config.warnRatio },
              deleted: { $ne: true },
            },
            { sort: { usageRatio: -1 }, limit: 20 },
          );
          result.budgetAlerts = alerts.map((project) => ({
            projectId: project.projectId,
            projectName: project.projectName,
            usageRatio: project.usageRatio,
            level: new ProjectDashboard(project).budget(this.config.warnRatio)
              .level,
          }));
        }
        if (wants('awaitingReview'))
          result.awaitingReview = (
            await reader.find(
              'project',
              { status: 'submitted', deleted: { $ne: true } },
              { sort: { submittedAt: 1, projectId: 1 }, limit: 20 },
            )
          ).map(({ projectId, projectName, submittedAt }) => ({
            projectId,
            projectName,
            submittedAt,
          }));
        if (wants('trend'))
          result.trend = trend(
            await weeks('company'),
            now,
            this.config.timeZone,
          );
        if (wants('topProjects')) {
          const top = await reader.find(
            'projectTotal',
            {
              rankingWeek: weekStart(now, this.config.timeZone),
              deleted: false,
              minutes: { $gt: 0 },
            },
            { sort: { minutes: -1, projectId: 1 }, limit: 10 },
          );
          const projects = await reader.find('project', {
            projectId: { $in: top.map((row) => row.projectId) },
            deleted: { $ne: true },
          });
          result.topProjects = top.flatMap((row) => {
            const project = projects.find(
              (item) => item.projectId === row.projectId,
            );
            return project
              ? [
                  {
                    projectId: row.projectId,
                    projectName: project.projectName,
                    minutes: row.minutes,
                  },
                ]
              : [];
          });
        }
      } else if (kind === 'admin') {
        result = {
          users,
          ...(activityError
            ? { errors: { activityByDay: { code: 'DEPENDENCY_UNAVAILABLE' } } }
            : {}),
          activityByDay: activityError
            ? null
            : Array.from({ length: 30 }, (_, i) => {
                const day = addDays(
                  localDate(now, this.config.timeZone),
                  i - 29,
                );
                return {
                  day,
                  count: activity.find((item) => item.day === day)?.count ?? 0,
                };
              }),
        };
      } else throw new DashboardError('VALIDATION_ERROR', 400);
      if (input.widgets !== undefined) {
        if (typeof input.widgets !== 'string' || input.widgets.length > 500)
          throw new DashboardError('VALIDATION_ERROR', 400);
        const keys = new Set(input.widgets.split(','));
        result = Object.fromEntries(
          Object.entries(result).filter(([key]) => keys.has(key)),
        );
      }
      return { ...result, asOf: now.toISOString() };
    });
  }
}
