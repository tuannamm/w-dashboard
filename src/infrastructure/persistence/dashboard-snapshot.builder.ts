import type { Collection, ClientSession } from 'mongoose';
import type { DashboardConfig } from '../../bootstrap/config';
import {
  addDays,
  emptyTasks,
  ProjectDashboard,
  weekStart,
  type Row,
} from '../../domain/dashboard';
import { DashboardMapper } from './dashboard-persistence.entity';

export async function rebuildProjectRanking(
  rows: Collection<any>,
  generation: string,
  collectionName: string,
  rankingWeek: string,
  session?: ClientSession,
): Promise<void> {
  const options = { session };
  await rows.deleteMany({ generation, kind: 'projectTotal' }, options);
  const totals = rows.aggregate(
    [
      {
        $match: {
          generation,
          kind: 'week',
          scopeType: 'p',
          weekStart: { $gte: addDays(rankingWeek, -77), $lte: rankingWeek },
        },
      },
      { $group: { _id: '$projectId', minutes: { $sum: '$loggedMinutes' } } },
      {
        $lookup: {
          from: collectionName,
          let: { id: '$_id' },
          pipeline: [
            {
              $match: {
                generation,
                kind: 'project',
                deleted: { $ne: true },
                $expr: { $eq: ['$projectId', '$$id'] },
              },
            },
            { $limit: 1 },
            { $project: { _id: 1 } },
          ],
          as: 'project',
        },
      },
      { $match: { 'project.0': { $exists: true }, minutes: { $gt: 0 } } },
    ],
    options,
  );
  let batch: any[] = [];
  for await (const row of totals) {
    const entity = DashboardMapper.entity(generation, 'projectTotal', row._id, {
      projectId: row._id,
      minutes: row.minutes,
      rankingWeek,
      deleted: false,
    });
    batch.push({
      replaceOne: {
        filter: { _id: entity._id },
        replacement: entity,
        upsert: true,
      },
    });
    if (batch.length === 500) {
      await rows.bulkWrite(batch, options);
      batch = [];
    }
  }
  if (batch.length) await rows.bulkWrite(batch, options);
}

export class DashboardSnapshotBuilder {
  readonly rankingWeek: string;
  constructor(
    private readonly rows: Collection<any>,
    private readonly generation: string,
    private readonly collectionName: string,
    private readonly config: DashboardConfig,
  ) {
    this.rankingWeek = weekStart(new Date(), config.timeZone);
  }
  async load(kind: string, items: Row[]): Promise<void> {
    const cutoff = Date.now() - 7 * 86400000;
    const retained = items.filter(
      (item) =>
        !item.deleted ||
        !Number.isFinite(Date.parse(item.deletedAt)) ||
        Date.parse(item.deletedAt) >= cutoff,
    );
    const operations = retained.map((item) => {
      const key =
        kind === 'timesheet'
          ? `${item.projectId}:${item.weekStart}`
          : item[
              {
                project: 'projectId',
                task: 'taskId',
                entry: 'entryId',
                approval: 'id',
                projectType: 'typeId',
                taskType: 'typeId',
              }[kind]!
            ];
      const state = { ...item };
      if (kind === 'project')
        state.usageRatio = new ProjectDashboard(state).budget(
          this.config.warnRatio,
        ).usageRatio;
      if (kind === 'timesheet') {
        state.historicalEntries =
          item.hasEntries &&
          item.weekStart <
            addDays(weekStart(new Date(), this.config.timeZone), -84);
        state.entryCount = 0;
        state.hasEntries = state.historicalEntries;
      }
      if (kind === 'approval')
        Object.assign(state, {
          requestId: item.id,
          projectId: item.scope?.type === 'project' ? item.scope.id : undefined,
          subjectType: item.subject.type,
          status: 'pending',
          entityVersion: Date.parse(item.createdAt) * 2,
        });
      if (state.deleted)
        state.tombstonedAt =
          item.tombstonedAt ??
          (Number.isFinite(Date.parse(item.deletedAt))
            ? new Date(item.deletedAt)
            : new Date());
      if (typeof key !== 'string' || !Number.isSafeInteger(state.entityVersion))
        throw new Error('Invalid dashboard snapshot entity');
      const entity = DashboardMapper.entity(this.generation, kind, key, state);
      return {
        updateOne: {
          filter: { _id: entity._id },
          update: [
            {
              $replaceWith: {
                $cond: [
                  {
                    $gt: [
                      state.entityVersion,
                      { $ifNull: ['$entityVersion', -2] },
                    ],
                  },
                  { $literal: entity },
                  '$$ROOT',
                ],
              },
            },
          ],
          upsert: true,
        },
      };
    });
    if (operations.length)
      await this.rows.bulkWrite(operations as any, { ordered: false });
  }
  private async write(
    cursor: AsyncIterable<Row>,
    map: (row: Row) => Row,
  ): Promise<void> {
    let batch: Row[] = [];
    for await (const row of cursor) {
      batch.push(map(row));
      if (batch.length === 500) {
        await this.rows.bulkWrite(batch as any, { ordered: false });
        batch = [];
      }
    }
    if (batch.length)
      await this.rows.bulkWrite(batch as any, { ordered: false });
  }
  private replace(kind: string, key: string, row: Row): Row {
    const entity = DashboardMapper.entity(this.generation, kind, key, row);
    return {
      replaceOne: {
        filter: { _id: entity._id },
        replacement: entity,
        upsert: true,
      },
    };
  }
  async rebuild(): Promise<void> {
    const generation = this.generation;
    await this.write(
      this.rows.aggregate([
        { $match: { generation, kind: 'task', deleted: { $ne: true } } },
        {
          $lookup: {
            from: this.collectionName,
            let: { id: '$projectId' },
            pipeline: [
              {
                $match: {
                  generation,
                  kind: 'project',
                  $expr: { $eq: ['$projectId', '$$id'] },
                },
              },
              { $project: { status: 1, deleted: 1 } },
            ],
            as: 'project',
          },
        },
        {
          $match: {
            'project.deleted': { $ne: true },
            'project.status': { $ne: 'archived' },
          },
        },
        {
          $project: {
            status: 1,
            scopes: {
              $concatArrays: [
                [
                  {
                    scope: { $concat: ['t:', { $ifNull: ['$typeId', ''] }] },
                    typeId: { $ifNull: ['$typeId', null] },
                  },
                  {
                    scope: { $concat: ['p:', '$projectId'] },
                    projectId: '$projectId',
                  },
                ],
                {
                  $cond: [
                    { $ne: [{ $ifNull: ['$assigneeId', null] }, null] },
                    [
                      {
                        scope: { $concat: ['u:', '$assigneeId'] },
                        userId: '$assigneeId',
                      },
                    ],
                    [],
                  ],
                },
              ],
            },
          },
        },
        { $unwind: '$scopes' },
        {
          $group: {
            _id: { scope: '$scopes.scope', status: '$status' },
            count: { $sum: 1 },
            projectId: { $first: '$scopes.projectId' },
            userId: { $first: '$scopes.userId' },
            typeId: { $first: '$scopes.typeId' },
          },
        },
        {
          $group: {
            _id: '$_id.scope',
            counts: { $push: { status: '$_id.status', count: '$count' } },
            projectId: { $first: '$projectId' },
            userId: { $first: '$userId' },
            typeId: { $first: '$typeId' },
          },
        },
      ]) as any,
      (row) => {
        const counters: Row = emptyTasks();
        for (const item of row.counts) counters[item.status] = item.count;
        if (row._id.startsWith('t:'))
          return this.replace('typeCount', row._id, {
            ...counters,
            scope: 't',
            typeId: row.typeId,
          });
        return this.replace('taskCounts', row._id, {
          ...counters,
          ...(row.projectId ? { projectId: row.projectId } : {}),
          ...(row.userId ? { userId: row.userId } : {}),
        });
      },
    );
    await this.write(
      this.rows.aggregate([
        {
          $match: {
            generation,
            kind: 'project',
            deleted: { $ne: true },
            status: { $ne: 'archived' },
            entityVersion: { $exists: true },
          },
        },
        {
          $group: {
            _id: { $ifNull: ['$typeId', null] },
            count: { $sum: 1 },
          },
        },
      ]) as any,
      (row) =>
        this.replace('typeCount', `p:${row._id ?? ''}`, {
          scope: 'p',
          typeId: row._id,
          count: row.count,
        }),
    );
    await this.write(
      this.rows.aggregate([
        { $match: { generation, kind: 'entry', deleted: { $ne: true } } },
        {
          $project: {
            weekStart: 1,
            minutes: 1,
            approvedMinutes: 1,
            scopes: [
              {
                scope: { $concat: ['p:', '$projectId'] },
                projectId: '$projectId',
              },
              { scope: { $concat: ['u:', '$userId'] }, userId: '$userId' },
              { scope: 'company' },
              {
                scope: { $concat: ['pu:', '$projectId', ':', '$userId'] },
                projectId: '$projectId',
                userId: '$userId',
              },
            ],
          },
        },
        { $unwind: '$scopes' },
        {
          $group: {
            _id: { scope: '$scopes.scope', weekStart: '$weekStart' },
            loggedMinutes: { $sum: '$minutes' },
            approvedMinutes: { $sum: { $ifNull: ['$approvedMinutes', 0] } },
            projectId: { $first: '$scopes.projectId' },
            userId: { $first: '$scopes.userId' },
          },
        },
      ]) as any,
      (row) =>
        this.replace('week', `${row._id.scope}:${row._id.weekStart}`, {
          scope: row._id.scope,
          scopeType: row._id.scope.split(':')[0],
          weekStart: row._id.weekStart,
          loggedMinutes: row.loggedMinutes,
          approvedMinutes: row.approvedMinutes,
          ...(row.projectId ? { projectId: row.projectId } : {}),
          ...(row.userId ? { userId: row.userId } : {}),
        }),
    );
    await this.write(
      this.rows.aggregate([
        { $match: { generation, kind: 'entry', deleted: { $ne: true } } },
        {
          $group: {
            _id: { userId: '$userId', day: '$workDate' },
            minutes: { $sum: '$minutes' },
          },
        },
      ]) as any,
      (row) =>
        this.replace('day', `${row._id.userId}:${row._id.day}`, {
          ...row._id,
          minutes: row.minutes,
        }),
    );
    await this.write(
      this.rows.aggregate([
        { $match: { generation, kind: 'entry', deleted: { $ne: true } } },
        {
          $group: {
            _id: { projectId: '$projectId', weekStart: '$weekStart' },
            count: { $sum: 1 },
          },
        },
      ]) as any,
      (row) => {
        const entity = DashboardMapper.entity(
          generation,
          'timesheet',
          `${row._id.projectId}:${row._id.weekStart}`,
          { ...row._id, status: 'draft', entityVersion: -1 },
        );
        return {
          updateOne: {
            filter: { _id: entity._id },
            update: {
              $setOnInsert: entity,
              $set: { entryCount: row.count, hasEntries: true },
            },
            upsert: true,
          },
        };
      },
    );
    await rebuildProjectRanking(
      this.rows,
      generation,
      this.collectionName,
      this.rankingWeek,
    );
  }
}
