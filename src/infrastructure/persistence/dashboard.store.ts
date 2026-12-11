import {
  DashboardSnapshotBuilder,
  rebuildProjectRanking,
} from './dashboard-snapshot.builder';
import { DashboardQueries } from '../../application/dashboard-queries';
import { randomUUID } from 'node:crypto';
import { Logger } from '@nestjs/common';
import {
  UnitOfWork,
  type DatabaseConnection,
} from '@lib-infrastructure/database';
import type { Collection } from 'mongoose';
import type {
  Actor,
  DashboardSignal,
  DashboardStore,
  DashboardReadContext,
  SnapshotRpc,
} from '../../application/ports/dashboard.port';
import type { DashboardConfig } from '../../bootstrap/config';
import {
  ProjectDashboard,
  TASK_STATUSES,
  VersionedRow,
  addDays,
  weekStart,
  type DashboardEvent,
  type Row,
} from '../../domain/dashboard';
import { DashboardMapper, ROW_INDEXES } from './dashboard-persistence.entity';

// Bump when the read model gains rows that existing data must be rebuilt into.
const READ_MODEL_VERSION = 2;
const outdated = (active: Row | null) =>
  !active?.lastReconciledAt ||
  (active.readModelVersion ?? 1) < READ_MODEL_VERSION;
const identity = (generation: string, kind: string, key: string) =>
  JSON.stringify([generation, kind, key]);
const transient = (): never => {
  const error = new Error('Dashboard generation changed');
  Object.assign(error, { errorLabels: ['TransientTransactionError'] });
  throw error;
};

export class MongoDashboardStore implements DashboardStore {
  readonly rows: Collection<any>;
  readonly staging: Collection<any>;
  readonly control: Collection<any>;
  readonly journal: Collection<any>;
  private readonly logger = new Logger(MongoDashboardStore.name);
  readonly queries: DashboardQueries;
  private readonly consumerId = `consumer:${randomUUID()}`;

  constructor(
    private readonly connection: DatabaseConnection,
    private readonly uow: UnitOfWork,
    private readonly config: DashboardConfig,
    private readonly signal: DashboardSignal,
    private readonly rpc: SnapshotRpc,
  ) {
    const db = connection.db!;
    this.rows = db.collection(config.rowsCollection) as any;
    this.staging = db.collection(config.stagingCollection) as any;
    this.control = db.collection(config.controlCollection) as any;
    this.journal = db.collection(config.journalCollection) as any;
    this.queries = new DashboardQueries(this, config, rpc);
  }

  async initialize(): Promise<void> {
    for (const collection of [this.rows, this.staging]) {
      for (const index of ROW_INDEXES)
        await collection.createIndex(index.fields as any, index.options);
    }
    await this.journal.createIndex(
      { runId: 1, applied: 1, _id: 1 },
      { name: 'dashboard_journal_pending' },
    );
    await this.journal.createIndex(
      { expiresAt: 1 },
      { expireAfterSeconds: 0, name: 'dashboard_journal_ttl' },
    );
    await this.control.updateOne(
      { _id: 'active' },
      { $setOnInsert: { generation: 'initial', revision: 0 } },
      { upsert: true },
    );
    await this.uow.run(async () => {
      await this.control.updateOne(
        { _id: 'active' },
        { $inc: { revision: 1 } },
        this.options(),
      );
      await this.control.updateOne(
        { _id: this.consumerId },
        { $set: { recordType: 'consumer', touchedAt: new Date() } },
        { ...this.options(), upsert: true },
      );
    });
  }

  private options() {
    return { session: this.uow.currentSession() };
  }
  private async row(
    collection: Collection<any>,
    generation: string,
    kind: string,
    key: string,
  ): Promise<Row | null> {
    return collection.findOne(
      { _id: identity(generation, kind, key) },
      this.options(),
    );
  }
  private async save(
    collection: Collection<any>,
    generation: string,
    kind: string,
    key: string,
    row: Row,
  ): Promise<void> {
    await collection.replaceOne(
      { _id: identity(generation, kind, key) },
      DashboardMapper.entity(generation, kind, key, row),
      { ...this.options(), upsert: true },
    );
  }
  private async inc(
    collection: Collection<any>,
    generation: string,
    kind: string,
    key: string,
    fields: Row,
    counters: Row,
  ): Promise<void> {
    await collection.updateOne(
      { _id: identity(generation, kind, key) },
      {
        $setOnInsert: { generation, kind, rowKey: key, ...fields },
        $inc: counters,
      },
      { ...this.options(), upsert: true },
    );
  }

  private async typeCount(
    collection: Collection<any>,
    generation: string,
    scope: 'p' | 't',
    typeId: string | null,
    field: string,
    sign: number,
  ): Promise<void> {
    const key = `${scope}:${typeId ?? ''}`;
    await this.inc(
      collection,
      generation,
      'typeCount',
      key,
      { scope, typeId },
      { [field]: sign },
    );
    if (sign > 0) return;
    // A removal of something never counted means the model is behind its source.
    const clamped = await collection.updateOne(
      { _id: identity(generation, 'typeCount', key), [field]: { $lt: 0 } },
      { $set: { [field]: 0 } },
      this.options(),
    );
    if (clamped.modifiedCount)
      this.logger.warn(
        `Dashboard type counter ${key}.${field} clamped at zero; reconciliation will correct it`,
      );
  }

  async isEmpty(): Promise<boolean> {
    const active = await this.control.findOne({ _id: 'active' });
    const rows = active!.collection === 'staging' ? this.staging : this.rows;
    return !(await rows.findOne({
      generation: active!.generation,
      kind: 'project',
      deleted: { $ne: true },
    }));
  }
  async needsReconciliation(): Promise<boolean> {
    return outdated(await this.control.findOne({ _id: 'active' }));
  }

  async consume(event: DashboardEvent): Promise<void> {
    await this.uow.run(async () => {
      const active = await this.control.findOne(
        { _id: 'active' },
        this.options(),
      );
      const rows = active!.collection === 'staging' ? this.staging : this.rows;
      // Each instance touches its own fence; only a generation swap touches all fences.
      await this.control.updateOne(
        { _id: this.consumerId },
        {
          $set: { recordType: 'consumer', touchedAt: new Date() },
          $inc: { revision: 1 },
        },
        { ...this.options(), upsert: true },
      );
      if (event.type === 'user')
        await this.control.updateOne(
          { _id: 'users' },
          { $inc: { revision: 1 } },
          { ...this.options(), upsert: true },
        );
      if (active!.runId)
        await this.journal.insertOne(
          {
            _id: `${active!.runId}:${event.id}`,
            runId: active!.runId,
            applied: false,
            event,
            expiresAt: new Date(Date.now() + 7 * 86400000),
          },
          this.options(),
        );
      const changed = await this.apply(rows, active!.generation, event);
      if (changed) {
        const projectId = event.data.projectId ?? event.data.scope?.projectId;
        const project = projectId
          ? await this.row(rows, active!.generation, 'project', projectId)
          : undefined;
        this.uow.afterCommit(() => {
          this.signal.changed(
            { ...event, data: { ...event.data, projectId } },
            project ?? undefined,
          );
        });
      }
    });
  }

  private async taskContribution(
    collection: Collection<any>,
    generation: string,
    row: Row | null,
    sign: number,
    force = false,
  ): Promise<void> {
    if (!row || row.deleted || !TASK_STATUSES.includes(row.status)) return;
    if (!force) {
      const project = await this.row(
        collection,
        generation,
        'project',
        row.projectId,
      );
      if (project?.deleted || project?.status === 'archived') return;
    }
    await this.inc(
      collection,
      generation,
      'taskCounts',
      `p:${row.projectId}`,
      { projectId: row.projectId },
      { [row.status]: sign },
    );
    await this.typeCount(
      collection,
      generation,
      't',
      row.typeId ?? null,
      row.status,
      sign,
    );
    if (row.assigneeId)
      await this.inc(
        collection,
        generation,
        'taskCounts',
        `u:${row.assigneeId}`,
        { userId: row.assigneeId },
        { [row.status]: sign },
      );
  }

  private async minuteContribution(
    collection: Collection<any>,
    generation: string,
    row: Row | null,
    sign: number,
    rankingWeek: string,
  ): Promise<void> {
    if (!row || row.deleted) return;
    if (
      row.weekStart >= addDays(rankingWeek, -77) &&
      row.weekStart <= rankingWeek
    ) {
      await this.inc(
        collection,
        generation,
        'projectTotal',
        row.projectId,
        { projectId: row.projectId, rankingWeek, deleted: false },
        { minutes: sign * row.minutes },
      );
    }
    const counters = {
      loggedMinutes: sign * row.minutes,
      approvedMinutes: sign * (row.approvedMinutes ?? 0),
    };
    for (const [scope, fields] of [
      [`p:${row.projectId}`, { projectId: row.projectId }],
      [`u:${row.userId}`, { userId: row.userId }],
      ['company', {}],
      [
        `pu:${row.projectId}:${row.userId}`,
        { projectId: row.projectId, userId: row.userId },
      ],
    ] as Array<[string, Row]>)
      await this.inc(
        collection,
        generation,
        'week',
        `${scope}:${row.weekStart}`,
        {
          ...fields,
          scope,
          scopeType: scope.split(':')[0],
          weekStart: row.weekStart,
        },
        counters,
      );
    await this.inc(
      collection,
      generation,
      'day',
      `${row.userId}:${row.workDate}`,
      { userId: row.userId, day: row.workDate },
      { minutes: sign * row.minutes },
    );
  }

  private async versioned(
    collection: Collection<any>,
    generation: string,
    kind: string,
    key: string,
    incoming: Row,
  ): Promise<boolean> {
    const previous = await this.row(collection, generation, kind, key);
    const next = VersionedRow.merge(previous, incoming);
    if (!next) return false;
    if (kind === 'task') {
      await collection.updateOne(
        { _id: identity(generation, 'project', next.projectId) },
        { $inc: { taskRevision: 1 } },
        this.options(),
      );
      await this.taskContribution(collection, generation, previous, -1);
      await this.taskContribution(collection, generation, next, 1);
    }
    if (kind === 'entry') {
      const rankingWeek =
        (
          await this.control.findOne(
            { _id: `ranking:${generation}` },
            this.options(),
          )
        )?.week ?? weekStart(new Date(), this.config.timeZone);
      await this.minuteContribution(
        collection,
        generation,
        previous,
        -1,
        rankingWeek,
      );
      await this.minuteContribution(
        collection,
        generation,
        next,
        1,
        rankingWeek,
      );
      if (!next.deleted) {
        const sheetKey = `${next.projectId}:${next.weekStart}`;
        await collection.updateOne(
          { _id: identity(generation, 'timesheet', sheetKey) },
          {
            $setOnInsert: {
              generation,
              kind: 'timesheet',
              rowKey: sheetKey,
              projectId: next.projectId,
              weekStart: next.weekStart,
              status: 'draft',
              entityVersion: -1,
            },
            $set: { hasEntries: true },
          },
          { ...this.options(), upsert: true },
        );
      }
      const changes = new Map<string, { row: Row; delta: number }>();
      for (const [state, sign] of [
        [previous, -1],
        [next, 1],
      ] as Array<[Row | null, number]>) {
        if (!state || state.deleted) continue;
        const sheetKey = `${state.projectId}:${state.weekStart}`;
        const old = changes.get(sheetKey);
        changes.set(sheetKey, { row: state, delta: (old?.delta ?? 0) + sign });
      }
      for (const [sheetKey, change] of changes) {
        const sheet = await collection.findOneAndUpdate(
          { _id: identity(generation, 'timesheet', sheetKey) },
          { $inc: { entryCount: change.delta } },
          { ...this.options(), returnDocument: 'after' },
        );
        if (sheet)
          await collection.updateOne(
            { _id: sheet._id },
            {
              $set: {
                hasEntries:
                  sheet.historicalEntries === true || sheet.entryCount > 0,
              },
            },
            this.options(),
          );
      }
    }
    if (kind === 'project') {
      await collection.updateOne(
        { _id: identity(generation, 'projectTotal', next.projectId) },
        {
          $setOnInsert: {
            generation,
            kind: 'projectTotal',
            rowKey: next.projectId,
            projectId: next.projectId,
            minutes: 0,
            rankingWeek: weekStart(new Date(), this.config.timeZone),
          },
          $set: { deleted: next.deleted === true },
        },
        { ...this.options(), upsert: true },
      );
      const visible = (project: Row | null) =>
        !project?.deleted && project?.status !== 'archived';
      // A row created by budget_changed alone has no version and was never counted.
      for (const [state, sign] of [
        [previous, -1],
        [next, 1],
      ] as Array<[Row | null, number]>)
        if (state?.entityVersion !== undefined && visible(state))
          await this.typeCount(
            collection,
            generation,
            'p',
            state.typeId ?? null,
            'count',
            sign,
          );
      if (visible(previous) !== visible(next)) {
        const tasks = collection.find(
          {
            generation,
            kind: 'task',
            projectId: next.projectId,
            deleted: { $ne: true },
          },
          this.options(),
        );
        for await (const task of tasks)
          await this.taskContribution(
            collection,
            generation,
            task,
            visible(next) ? 1 : -1,
            true,
          );
      }
      // Budget has a separate monotonic sequence and must survive unrelated project versions.
      if (
        previous &&
        Number(previous.budgetSeq ?? -1) > Number(incoming.budgetSeq ?? -1)
      ) {
        for (const field of [
          'budgetMinutes',
          'consumedMinutes',
          'reservedMinutes',
          'budgetSeq',
        ])
          next[field] = previous[field];
      }
      next.usageRatio = new ProjectDashboard(next).budget(
        this.config.warnRatio,
      ).usageRatio;
    }
    if (next.deleted || (kind === 'approval' && next.status !== 'pending'))
      next.tombstonedAt = previous?.tombstonedAt ?? new Date();
    await this.save(collection, generation, kind, key, next);
    return true;
  }

  private async apply(
    collection: Collection<any>,
    generation: string,
    event: DashboardEvent,
  ): Promise<boolean> {
    const data = event.data;
    const action = event.action;
    const version = data.entityVersion ?? Date.parse(event.occurredAt);
    let changed = false;
    if (!Number.isFinite(version))
      throw new Error('Invalid dashboard event entityVersion/occurredAt');
    if (event.type === 'project') {
      if (action === 'budget_changed') {
        const previous = await this.row(
          collection,
          generation,
          'project',
          data.projectId,
        );
        if (Number(previous?.budgetSeq ?? -1) < data.budgetSeq) {
          const next = { ...previous, ...data };
          next.usageRatio = new ProjectDashboard(next).budget(
            this.config.warnRatio,
          ).usageRatio;
          await this.save(
            collection,
            generation,
            'project',
            data.projectId,
            next,
          );
          changed = true;
        }
      } else {
        const previous = await this.row(
          collection,
          generation,
          'project',
          data.projectId,
        );
        const incoming: Row = { ...data, entityVersion: version };
        if (action === 'deleted') incoming.deleted = true;
        if (action === 'member_added' && !data.memberIds)
          incoming.memberIds = [
            ...new Set([...(previous?.memberIds ?? []), data.userId]),
          ];
        if (action === 'member_removed' && !data.memberIds)
          incoming.memberIds = (previous?.memberIds ?? []).filter(
            (id: string) => id !== data.userId,
          );
        if (action === 'submitted') {
          incoming.status = data.status ?? 'submitted';
          incoming.submittedAt = data.submittedAt ?? event.occurredAt;
        }
        if (action === 'review_approved')
          incoming.status = data.status ?? 'completed';
        if (action === 'review_rejected')
          incoming.status = data.status ?? 'active';
        changed = await this.versioned(
          collection,
          generation,
          'project',
          data.projectId,
          incoming,
        );
      }
    } else if (event.type === 'task') {
      // Legacy notification facts without versions accompany a versioned status_changed fact.
      if (
        data.entityVersion !== undefined ||
        !['completed', 'review_requested'].includes(action)
      )
        changed = await this.versioned(
          collection,
          generation,
          'task',
          data.taskId,
          {
            ...data,
            status:
              data.to ??
              data.status ??
              (action === 'completed' ? 'done' : 'in_review'),
            entityVersion: version,
            deleted: action === 'deleted' || data.deleted === true,
          },
        );
    } else if (event.type === 'time_entry') {
      changed = await this.versioned(
        collection,
        generation,
        'entry',
        data.entryId,
        {
          ...data,
          approvedMinutes: data.approvedMinutes ?? null,
          entityVersion: version,
          deleted: action === 'deleted' || data.deleted === true,
        },
      );
    } else if (event.type === 'timesheet') {
      changed = await this.versioned(
        collection,
        generation,
        'timesheet',
        `${data.projectId}:${data.weekStart}`,
        {
          ...data,
          entityVersion: version,
          status: data.status ?? action,
          hasEntries: data.hasEntries ?? true,
        },
      );
    } else if (event.type === 'approval_request') {
      const requestId = data.requestId ?? data.id;
      changed = await this.versioned(
        collection,
        generation,
        'approval',
        requestId,
        {
          ...data,
          requestId,
          projectId: data.scope?.projectId,
          subjectType: data.subject?.type,
          entityVersion: version * 2 + (action === 'created' ? 0 : 1),
          status: action === 'created' ? 'pending' : action,
          createdAt: data.createdAt ?? event.occurredAt,
        },
      );
    } else if (event.type === 'project_type' || event.type === 'task_type') {
      changed = await this.versioned(
        collection,
        generation,
        event.type === 'project_type' ? 'projectType' : 'taskType',
        data.typeId,
        { ...data, entityVersion: version },
      );
    } else if (event.type === 'user') changed = true;
    return changed;
  }

  query(kind: string, actor: Actor, input: Row): Promise<Row> {
    return this.queries.query(kind, actor, input);
  }
  async userRevision(): Promise<number> {
    return (await this.control.findOne({ _id: 'users' }))?.revision ?? 0;
  }
  async prepareProjectRanking(week: string): Promise<void> {
    await this.uow.run(async () => {
      const active = await this.control.findOne(
        { _id: 'active' },
        this.options(),
      );
      const generation = active!.generation;
      const marker = await this.control.findOne(
        { _id: `ranking:${generation}` },
        this.options(),
      );
      if (marker?.week === week) return;
      // A once-per-week refresh shares the swap fence so entry deltas cannot cross it.
      await this.control.updateMany(
        { recordType: 'consumer' },
        { $inc: { revision: 1 } },
        this.options(),
      );
      const fenced = await this.control.updateOne(
        { _id: 'active', generation, revision: active!.revision },
        { $inc: { revision: 1 } },
        this.options(),
      );
      if (!fenced.modifiedCount) transient();
      const rows = active!.collection === 'staging' ? this.staging : this.rows;
      await rebuildProjectRanking(
        rows,
        generation,
        active!.collection === 'staging'
          ? this.config.stagingCollection
          : this.config.rowsCollection,
        week,
        this.uow.currentSession(),
      );
      await this.control.updateOne(
        { _id: `ranking:${generation}` },
        { $set: { week } },
        { ...this.options(), upsert: true },
      );
    });
  }
  async withSnapshot<T>(
    run: (reader: DashboardReadContext) => Promise<T>,
  ): Promise<T> {
    return this.uow.run(async () => {
      const active = await this.control.findOne(
        { _id: 'active' },
        this.options(),
      );
      const generation = active!.generation;
      const rows = active!.collection === 'staging' ? this.staging : this.rows;
      return run({
        generation,
        collectionName:
          active!.collection === 'staging'
            ? this.config.stagingCollection
            : this.config.rowsCollection,
        one: (kind, key) => this.row(rows, generation, kind, key),
        find: async (kind, filter = {}, options = {}) => {
          let query = rows.find(
            { ...filter, generation, kind },
            this.options(),
          );
          if (options.sort) query = query.sort(options.sort);
          if (options.limit) query = query.limit(options.limit);
          return query.toArray();
        },
        count: (kind, filter = {}) =>
          rows.countDocuments({ ...filter, generation, kind }, this.options()),
        aggregate: (pipeline) =>
          rows
            .aggregate(
              [{ $match: { generation } }, ...pipeline],
              this.options(),
            )
            .toArray(),
      });
    });
  }

  private async discrepancies(
    stage: Collection<any>,
    generation: string,
    live: Collection<any>,
    liveGeneration: string,
  ): Promise<number> {
    const staged = await stage.countDocuments({ generation });
    const current = await live.countDocuments({ generation: liveGeneration });
    return Math.abs(staged - current);
  }

  async reconcile(
    pull: SnapshotRpc,
    options: { scheduleKey?: string; onlyUninitialized?: boolean } = {},
  ): Promise<void> {
    const runId = randomUUID();
    const owner = randomUUID();
    const lease = await this.control
      .findOneAndUpdate(
        {
          _id: 'lease',
          $or: [{ until: { $lte: new Date() } }, { until: { $exists: false } }],
        },
        { $set: { owner, until: new Date(Date.now() + this.config.leaseMs) } },
        { returnDocument: 'after' },
      )
      .catch(() => null);
    if (!lease) {
      try {
        await this.control.insertOne({
          _id: 'lease',
          owner,
          until: new Date(Date.now() + this.config.leaseMs),
        });
      } catch (error) {
        if ((error as Row).code === 11000) return;
        throw error;
      }
    }
    const before = await this.control.findOne({ _id: 'active' });
    if (
      (options.onlyUninitialized && !outdated(before)) ||
      (options.scheduleKey && before?.lastScheduleKey === options.scheduleKey)
    ) {
      await this.control.updateOne(
        { _id: 'lease', owner },
        { $set: { until: new Date(0) } },
      );
      return;
    }
    const stageName = before!.collection === 'staging' ? 'rows' : 'staging';
    const stage = stageName === 'rows' ? this.rows : this.staging;
    const builder = new DashboardSnapshotBuilder(
      stage,
      runId,
      stageName === 'rows'
        ? this.config.rowsCollection
        : this.config.stagingCollection,
      this.config,
    );
    const tombstoneCutoff = new Date(Date.now() - 7 * 86400000);
    let heartbeatFailed = false;
    let committed = false;
    const heartbeat = setInterval(
      () => {
        void this.control
          .updateOne(
            { _id: 'lease', owner, until: { $gt: new Date() } },
            { $set: { until: new Date(Date.now() + this.config.leaseMs) } },
          )
          .then((result) => {
            if (!result.modifiedCount) heartbeatFailed = true;
          })
          .catch(() => {
            heartbeatFailed = true;
          });
      },
      Math.max(250, this.config.leaseMs / 3),
    );
    heartbeat.unref();
    try {
      // Capture abandoned generations before building; never delete the active scope.
      const obsolete = await Promise.all(
        [this.rows, this.staging].map(async (collection) => ({
          collection,
          generations: await collection.distinct('generation', {
            generation: { $ne: before!.generation },
          }),
        })),
      );
      if (
        heartbeatFailed ||
        !(await this.control.findOne({
          _id: 'lease',
          owner,
          until: { $gt: new Date() },
        }))
      )
        throw new Error('Dashboard reconciliation lease lost');
      for (const { collection, generations } of obsolete) {
        if (generations.length) {
          await collection.deleteMany({ generation: { $in: generations } });
          await this.control.deleteMany({
            _id: {
              $in: generations.map((generation) => `ranking:${generation}`),
            },
          });
        }
      }
      await this.uow.run(async () => {
        await this.control.updateOne(
          { _id: 'active' },
          { $set: { runId }, $inc: { revision: 1 } },
          this.options(),
        );
      });
      // Pending snapshots omit resolved requests. Preserve their terminal rows so a
      // late created event cannot resurrect a request resolved before reconciliation.
      const live = before!.collection === 'staging' ? this.staging : this.rows;
      const terminals = live.find({
        generation: before!.generation,
        kind: 'approval',
        status: { $ne: 'pending' },
        $or: [
          { tombstonedAt: { $gte: tombstoneCutoff } },
          { tombstonedAt: { $exists: false } },
        ],
      });
      for await (const terminal of terminals)
        await this.save(stage, runId, 'approval', terminal.rowKey, {
          ...DashboardMapper.domain(terminal),
          tombstonedAt: terminal.tombstonedAt ?? new Date(),
        });
      // Some source deletions remove the row physically. Keep known tombstones
      // across scope replacement so delayed older facts cannot revive those IDs.
      for (const kind of ['project', 'task', 'entry']) {
        const deleted = live.find({
          generation: before!.generation,
          kind,
          deleted: true,
          $or: [
            { tombstonedAt: { $gte: tombstoneCutoff } },
            { tombstonedAt: { $exists: false } },
          ],
        });
        for await (const row of deleted)
          await this.save(stage, runId, kind, row.rowKey, {
            ...DashboardMapper.domain(row),
            tombstonedAt: row.tombstonedAt ?? new Date(),
          });
      }
      const user = {
        sub: 'system:w-dashboard',
        iss: 'w-dashboard',
        permissions: [],
      };
      const paged = async (
        service: string,
        pattern: string,
        payload: Row,
        visit: (items: Row[]) => Promise<void>,
      ) => {
        let cursor: string | undefined;
        const seen = new Set<string>();
        do {
          if (heartbeatFailed)
            throw new Error('Dashboard reconciliation lease lost');
          const page = await pull.send(service, pattern, {
            ...payload,
            ...(cursor ? { cursor } : {}),
            limit: 500,
            user,
          });
          if (
            !Array.isArray(page.items) ||
            !page.pageInfo ||
            !(
              page.pageInfo.nextCursor === null ||
              typeof page.pageInfo.nextCursor === 'string'
            )
          )
            throw new Error('Invalid dashboard snapshot page');
          await visit(page.items);
          cursor = page.pageInfo.nextCursor ?? undefined;
          if (cursor && seen.has(cursor))
            throw new Error('Repeated dashboard snapshot cursor');
          if (cursor) seen.add(cursor);
        } while (cursor);
      };
      // The type catalogs are small and returned whole, without paging.
      for (const [pattern, kind] of [
        ['resource.projectTypes.list', 'projectType'],
        ['resource.taskTypes.list', 'taskType'],
      ]) {
        const result = await pull.send(this.config.resourceService, pattern, {
          user,
        });
        if (!Array.isArray(result.items))
          throw new Error('Invalid dashboard type list');
        await builder.load(
          kind,
          result.items.map(({ id, version, ...type }: Row) => ({
            ...type,
            typeId: id,
            entityVersion: version,
          })),
        );
      }
      for (const [snapshot, kind] of [
        ['projects', 'project', 'projectId'],
        ['tasks', 'task', 'taskId'],
        ['timesheets', 'timesheet', 'timesheetId'],
        ['timeEntries', 'entry', 'entryId'],
      ]) {
        await paged(
          this.config.resourceService,
          'resource.dashboard.snapshot',
          { kind: snapshot },
          (items) => builder.load(kind, items),
        );
      }
      await paged(
        this.config.approvalService,
        'approval.requests.listPending',
        {},
        (items) => builder.load('approval', items),
      );
      await builder.rebuild();
      await this.control.updateOne(
        { _id: `ranking:${runId}` },
        { $set: { week: builder.rankingWeek } },
        { upsert: true },
      );
      let replayedCount = 0;
      const drain = async () => {
        for (;;) {
          if (heartbeatFailed)
            throw new Error('Dashboard reconciliation lease lost');
          const batch = await this.journal
            .find({ runId, applied: false })
            .sort({ _id: 1 })
            .limit(100)
            .toArray();
          for (const item of batch)
            await this.uow.run(async () => {
              await this.apply(stage, runId, item.event);
              await this.journal.updateOne(
                { _id: item._id },
                { $set: { applied: true } },
                this.options(),
              );
            });
          replayedCount += batch.length;
          if (batch.length < 100) break;
        }
      };
      // Stage rows and replayed events share entity-version guards. Fencing the active
      // consumer registrations makes the journal tail and generation switch atomic.
      await drain();
      const discrepancyCount = await this.discrepancies(
        stage,
        runId,
        live,
        before!.generation,
      );
      await drain();
      let staged = await stage.countDocuments({ generation: runId });
      for (;;) {
        try {
          await this.uow.run(async () => {
            const locked = await this.control.updateOne(
              { _id: 'lease', owner, until: { $gt: new Date() } },
              { $set: { until: new Date(Date.now() + this.config.leaseMs) } },
              this.options(),
            );
            if (!locked.modifiedCount || heartbeatFailed)
              throw new Error('Dashboard reconciliation lease lost');
            const active = await this.control.findOne(
              { _id: 'active', runId },
              this.options(),
            );
            if (!active)
              throw new Error('Dashboard reconciliation was superseded');
            // Normal consumers write only their own registration, not the global pointer.
            // Registration itself increments pointer.revision, closing new-instance races.
            await this.control.updateMany(
              { recordType: 'consumer' },
              { $inc: { revision: 1 } },
              this.options(),
            );
            const pending = await this.journal.findOne(
              { runId, applied: false },
              this.options(),
            );
            // Replay no entities under the swap fence, even for a large project event.
            if (pending) throw new Error('DASHBOARD_SWAP_TAIL_FULL');
            const swapped = await this.control.updateOne(
              { _id: 'active', runId, revision: active.revision },
              {
                $set: {
                  generation: runId,
                  collection: stageName,
                  lastReconciledAt: new Date(),
                  readModelVersion: READ_MODEL_VERSION,
                  ...(options.scheduleKey
                    ? { lastScheduleKey: options.scheduleKey }
                    : {}),
                },
                $unset: { runId: '' },
                $inc: { revision: 1 },
              },
              this.options(),
            );
            if (!swapped.modifiedCount) transient();
            this.uow.afterCommit(() => {
              this.logger.log(
                JSON.stringify({
                  event: 'dashboard_reconciled',
                  runId,
                  discrepancies: discrepancyCount,
                  replayedEvents: replayedCount,
                  rowsBeforeTail: staged,
                }),
              );
            });
          });
          break;
        } catch (error) {
          if (
            !(error instanceof Error) ||
            error.message !== 'DASHBOARD_SWAP_TAIL_FULL'
          )
            throw error;
          await drain();
          staged = await stage.countDocuments({ generation: runId });
        }
      }
      committed = true;
      for (const collection of [this.rows, this.staging])
        await collection.updateMany(
          { generation: { $ne: runId }, expiresAt: { $exists: false } },
          { $set: { expiresAt: new Date(Date.now() + 86400000) } },
        );
    } finally {
      clearInterval(heartbeat);
      if (!committed)
        await stage.updateMany(
          { generation: runId },
          { $set: { expiresAt: new Date(Date.now() + 86400000) } },
        );
      await this.control.updateOne(
        { _id: 'active', runId },
        { $unset: { runId: '' }, $inc: { revision: 1 } },
      );
      await this.control.updateOne(
        { _id: 'lease', owner },
        { $set: { until: new Date(0) } },
      );
    }
  }
}
