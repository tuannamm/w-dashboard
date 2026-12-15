import 'reflect-metadata';
import { randomUUID } from 'node:crypto';
import { createServer } from 'node:net';
import { Logger, type INestApplication } from '@nestjs/common';
import {
  ClientProxyFactory,
  Transport,
  type ClientProxy,
  type MicroserviceOptions,
} from '@nestjs/microservices';
import { firstValueFrom } from 'rxjs';
import * as amqp from 'amqplib';
import {
  getDatabaseConnectionToken,
  type DatabaseConnection,
} from '@lib-infrastructure/database';
import {
  acquireTestInfra,
  createTestIndexes,
  type TestInfraScope,
} from '@lib-infrastructure/jest-preset/test-infra';
import { dashboardTestIndexes } from './index-specs';
import {
  RabbitMQService,
  startRabbitMQ,
  type RmqEvent,
} from '@lib-infrastructure/rabbitmq';
import { Test } from '@nestjs/testing';
import { EventConsumeRuntime } from '@lib-infrastructure/events';
import { DashboardMapper } from '../src/infrastructure/persistence/dashboard-persistence.entity';
import { resolveDashboardConfig } from '../src/bootstrap/config';
import { AppModule } from '../src/app.module';
import {
  DASHBOARD_RPC,
  DASHBOARD_SIGNAL,
  DASHBOARD_STORE,
  type Actor,
  type SnapshotRpc,
} from '../src/application/ports/dashboard.port';
import { DashboardReconciler } from '../src/infrastructure/reconciliation/dashboard-reconciler';
import { MongoDashboardStore } from '../src/infrastructure/persistence/dashboard.store';
import {
  addDays,
  localDate,
  weekStart,
  type DashboardEvent,
  type Row,
} from '../src/domain/dashboard';

const delay = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
async function until(check: () => Promise<boolean>, timeout = 15000) {
  const end = Date.now() + timeout;
  while (Date.now() < end) {
    if (await check()) return;
    await delay(30);
  }
  throw new Error('Dashboard condition timed out');
}
async function freePort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = (server.address() as { port: number }).port;
  await new Promise<void>((resolve) => server.close(() => resolve()));
  return port;
}
const actor = (userId: string, permissions: string[] = []): Actor => ({
  userId,
  permissions: new Set(permissions),
});
const project = (id = 'p1', version = 1): Row => ({
  projectId: id,
  projectName: id,
  key: id,
  status: 'active',
  managerId: 'pm',
  memberIds: ['u1', 'u2'],
  budgetMinutes: 100,
  consumedMinutes: 0,
  reservedMinutes: 0,
  entityVersion: version,
  budgetSeq: 0,
  deleted: false,
});
const task = (
  id = 't1',
  version = 1,
  status = 'todo',
  assigneeId: string | null = 'u1',
): Row => ({
  taskId: id,
  projectId: 'p1',
  status,
  assigneeId,
  entityVersion: version,
  deleted: false,
});
const entry = (id = 'e1', version = 1, minutes = 60, userId = 'u1'): Row => ({
  entryId: id,
  projectId: 'p1',
  taskId: 't1',
  userId,
  workDate: weekStart(new Date(), 'Asia/Ho_Chi_Minh'),
  weekStart: weekStart(new Date(), 'Asia/Ho_Chi_Minh'),
  minutes,
  approvedMinutes: null,
  entityVersion: version,
  deleted: false,
});
const event = (
  type: string,
  action: string,
  data: Row,
  id = randomUUID(),
): RmqEvent => ({
  id,
  type,
  action,
  data,
  source: 'w-test',
  version: 1,
  correlationId: id,
  occurredAt: new Date().toISOString(),
  actor: { type: 'system', id: 'w-test' },
});

describe('w-dashboard integration (shared Mongo replica set and RabbitMQ)', () => {
  const savedEnv = { ...process.env };
  const tag = randomUUID().slice(0, 8);
  let infra: TestInfraScope;
  let channel: amqp.Channel;
  let amqpConnection: amqp.ChannelModel;
  let app: INestApplication;
  let client: ClientProxy;
  let store: MongoDashboardStore;
  let rabbit: RabbitMQService;
  let connection: DatabaseConnection;
  let second: INestApplication | undefined;
  const signal = { changed: jest.fn() };
  const rpc = {
    send: jest.fn(
      async (
        _service: string,
        pattern: string,
        _payload: Row,
      ): Promise<any> => {
        if (pattern === 'identity.users.countByStatus')
          return { active: 7, disabled: 2, asOf: new Date().toISOString() };
        if (pattern === 'activity.countByDay')
          return {
            items: [
              { day: localDate(new Date(), 'Asia/Ho_Chi_Minh'), count: 4 },
            ],
            asOf: new Date().toISOString(),
          };
        throw new Error(`Unexpected RPC ${pattern}`);
      },
    ),
  };
  const query = (kind: string, who = actor('pm'), input: Row = {}) =>
    store.query(kind, who, input);
  const publish = (envelope: RmqEvent) => rabbit.publishEvent(envelope);
  const consume = (type: string, action: string, data: Row) =>
    store.consume(event(type, action, data) as DashboardEvent);

  async function createApp(): Promise<INestApplication> {
    process.env.HEALTH_PORT = String(await freePort());
    const module = await Test.createTestingModule({
      imports: [await AppModule.forRoot()],
    })
      .overrideProvider(DASHBOARD_RPC)
      .useValue(rpc)
      .overrideProvider(DASHBOARD_SIGNAL)
      .useValue(signal)
      .compile();
    const instance = module.createNestApplication({ logger: false });
    instance.connectMicroservice<MicroserviceOptions>({
      transport: Transport.TCP,
      options: { host: '127.0.0.1', port: 0 },
    });
    await instance.init();
    await startRabbitMQ(instance);
    await instance.startAllMicroservices();
    return instance;
  }
  beforeAll(async () => {
    infra = await acquireTestInfra({
      project: 'w-dashboard',
      suite: 'integration',
      services: ['mongo', 'rabbitmq'],
    });
    Object.assign(process.env, {
      SERVICE_NAME: 'w-dashboard',
      MONGODB_URI: infra.mongo!.uri,
      RABBITMQ_URI: infra.rabbitmq!.uri,
      RABBITMQ_QUEUE: `dashboard-${tag}`,
      RABBITMQ_EXCHANGE: `dashboard-events-${tag}`,
      RABBITMQ_DLX: `dashboard-${tag}.dlx`,
      RABBITMQ_DLQ: `dashboard-${tag}.dlq`,
      RABBITMQ_RETRY_DELAYS_MS: '100,200,400',
      SERVICE_DISCOVERY_DISABLED: 'true',
      DASHBOARD_RECONCILE_ENABLED: 'false',
      DASHBOARD_ROWS_COLLECTION: `dashboard_rows_${tag}`,
      DASHBOARD_STAGING_COLLECTION: `dashboard_staging_${tag}`,
      DASHBOARD_CONTROL_COLLECTION: `dashboard_control_${tag}`,
      DASHBOARD_JOURNAL_COLLECTION: `dashboard_journal_${tag}`,
      DASHBOARD_MONGODB_SOCKET_TIMEOUT_MS: '600000',
    });
    app = await createApp();
    store = app.get(DASHBOARD_STORE);
    connection = app.get(getDatabaseConnectionToken());
    await createTestIndexes(
      connection,
      dashboardTestIndexes({
        rows: `dashboard_rows_${tag}`,
        staging: `dashboard_staging_${tag}`,
        journal: `dashboard_journal_${tag}`,
      }),
    );
    rabbit = app.get(RabbitMQService);
    amqpConnection = await amqp.connect(infra.rabbitmq!.uri);
    channel = await amqpConnection.createChannel();
    await channel.bindQueue(
      process.env.RABBITMQ_QUEUE!,
      process.env.RABBITMQ_EXCHANGE!,
      '#',
    );
    const microservice = app.getMicroservices()[0];
    const port = (microservice.unwrap() as any).address().port;
    client = ClientProxyFactory.create({
      transport: Transport.TCP,
      options: { host: '127.0.0.1', port },
    });
  }, 120000);
  afterAll(async () => {
    client?.close();
    await second?.close();
    await app?.close();
    await channel?.close();
    await amqpConnection?.close();
    await infra?.cleanup();
    for (const key of Object.keys(process.env))
      if (!(key in savedEnv)) delete process.env[key];
    Object.assign(process.env, savedEnv);
  }, 30000);
  beforeEach(async () => {
    await second?.close();
    second = undefined;
    await store.rows.deleteMany({});
    await store.staging.deleteMany({});
    await store.journal.deleteMany({});
    await store.control.deleteMany({});
    await store.initialize();
    await connection
      .db!.collection('event_inbox')
      .deleteMany({ consumer: 'w-dashboard' });
    signal.changed.mockClear();
    rpc.send.mockClear();
  });

  it('deduplicates RabbitMQ delivery atomically with inbox and leaves the DLQ empty', async () => {
    const envelope = event('task', 'created', task());
    await publish(envelope);
    await publish(envelope);
    await publish(envelope);
    await until(
      async () => (await query('me', actor('u1'))).tasksByStatus.todo === 1,
    );
    await delay(150);
    expect((await query('me', actor('u1'))).tasksByStatus.todo).toBe(1);
    expect(
      await connection
        .db!.collection('event_inbox')
        .countDocuments({ eventId: envelope.id, consumer: 'w-dashboard' }),
    ).toBe(1);
    expect(signal.changed).toHaveBeenCalledTimes(1);
    expect(await channel.get(process.env.RABBITMQ_DLQ!, { noAck: true })).toBe(
      false,
    );
  });

  it('converges on out-of-order task status, assignment and deletion versions', async () => {
    await consume('project', 'created', project());
    await consume('task', 'status_changed', task('t1', 4, 'done', 'u2'));
    await consume('task', 'created', task('t1', 1));
    await consume('task', 'assigned', task('t1', 3, 'in_progress', 'u1'));
    expect((await query('me', actor('u1'))).tasksByStatus.todo).toBe(0);
    expect((await query('me', actor('u2'))).tasksByStatus.done).toBe(1);
    expect(
      (await query('projects.get', actor('pm'), { projectId: 'p1' }))
        .taskCounts,
    ).toEqual({ todo: 0, in_progress: 0, in_review: 0, done: 1 });
    await consume('task', 'deleted', {
      ...task('t1', 5, 'done', 'u2'),
      deleted: true,
    });
    await consume('task', 'created', task('t1', 1));
    expect((await query('me', actor('u2'))).tasksByStatus.done).toBe(0);
  });

  it('retries a transient handler failure and sends unsupported versions to the DLQ', async () => {
    const handler = jest
      .spyOn(store, 'consume')
      .mockRejectedValueOnce(new Error('temporary dependency failure'));
    const envelope = event('task', 'created', task());
    await publish(envelope);
    await until(
      async () => (await query('me', actor('u1'))).tasksByStatus.todo === 1,
    );
    expect(handler).toHaveBeenCalledTimes(2);
    handler.mockRestore();
    await publish({ ...event('task', 'created', task('bad')), version: 99 });
    await until(async () =>
      Boolean(await channel.get(process.env.RABBITMQ_DLQ!, { noAck: true })),
    );
    expect((await query('me', actor('u1'))).tasksByStatus.todo).toBe(1);
    expect(
      await connection
        .db!.collection('event_inbox')
        .countDocuments({ eventId: envelope.id }),
    ).toBe(1);
  });

  it('orders approval stamps without rewriting entries on timesheet status changes', async () => {
    await consume('time_entry', 'created', entry());
    const sheet = {
      timesheetId: 's1',
      projectId: 'p1',
      weekStart: entry().weekStart,
    };
    await consume('timesheet', 'submitted', { ...sheet, entityVersion: 2 });
    const cells = () =>
      store.rows.findOne({
        generation: 'initial',
        kind: 'week',
        scope: 'company',
      });
    await consume('timesheet', 'approved', {
      ...sheet,
      status: 'approved',
      entityVersion: 3,
    });
    await consume('time_entry', 'updated', {
      ...entry('e1', 2),
      approvedMinutes: 60,
    });
    await consume('timesheet', 'submitted', { ...sheet, entityVersion: 2 });
    expect(await cells()).toMatchObject({
      loggedMinutes: 60,
      approvedMinutes: 60,
    });
    await consume('time_entry', 'deleted', {
      ...entry('e1', 3, 0),
      deleted: true,
    });
    expect(
      (await store.rows.findOne({ generation: 'initial', kind: 'timesheet' }))
        ?.hasEntries,
    ).toBe(false);
  });

  it('moves minute cells by the old/new row difference, including owner/day changes and tombstones', async () => {
    await consume('time_entry', 'updated', entry('e1', 3, 90, 'u2'));
    await consume('time_entry', 'created', entry('e1', 1, 30));
    await consume('time_entry', 'updated', {
      ...entry('e1', 4, 120, 'u1'),
      workDate: addDays(entry().workDate, 1),
      approvedMinutes: 100,
    });
    expect((await query('me', actor('u2'))).trend.at(-1).loggedMinutes).toBe(0);
    const mine = await query('me', actor('u1'));
    expect(mine.weekDays[1].minutes).toBe(120);
    expect(mine.trend.at(-1)).toMatchObject({
      loggedMinutes: 120,
      approvedMinutes: 100,
    });
    await consume('time_entry', 'deleted', {
      ...entry('e1', 5, 0),
      deleted: true,
    });
    expect((await query('me', actor('u1'))).trend.at(-1).loggedMinutes).toBe(0);
    expect(
      (await query('company', actor('sm', ['approvals:decide']))).trend.at(-1)
        .loggedMinutes,
    ).toBe(0);
  });

  it('handles concurrent consumers without losing task or minute increments', async () => {
    second = await createApp();
    const events = Array.from({ length: 12 }, (_, i) =>
      event('task', 'created', task(`t-${i}`)),
    );
    await Promise.all(events.map(publish));
    await until(
      async () => (await query('me', actor('u1'))).tasksByStatus.todo === 12,
      30000,
    );
    const minutes = Array.from({ length: 8 }, (_, i) =>
      event('time_entry', 'created', entry(`e-${i}`, 1, 15)),
    );
    await Promise.all(minutes.map(publish));
    await until(
      async () =>
        (await query('me', actor('u1'))).trend.at(-1).loggedMinutes === 120,
      30000,
    );
    expect(await channel.get(process.env.RABBITMQ_DLQ!, { noAck: true })).toBe(
      false,
    );
  }, 65000);

  it('guards budgetSeq independently of project versions and resolves readiness from the read model', async () => {
    await consume('project', 'budget_changed', {
      projectId: 'p1',
      budgetMinutes: 100,
      consumedMinutes: 60,
      reservedMinutes: 30,
      budgetSeq: 4,
    });
    await consume('project', 'created', { ...project(), key: 'REAL-KEY' });
    await consume('project', 'budget_changed', {
      projectId: 'p1',
      budgetMinutes: 100,
      consumedMinutes: 10,
      reservedMinutes: 0,
      budgetSeq: 2,
    });
    await consume('task', 'created', task('t1', 1, 'done'));
    await consume('time_entry', 'created', entry());
    let card = await query('projects.get', actor('pm'), { projectId: 'p1' });
    expect(card.budget).toMatchObject({
      consumedMinutes: 60,
      reservedMinutes: 30,
      level: 'warn',
      usageRatio: 0.9,
    });
    expect(card.key).toBe('REAL-KEY');
    expect(card.readinessReasons).toEqual(['WEEK_NOT_APPROVED']);
    expect(card.weeksNeedingAction).toEqual([
      { weekStart: entry().weekStart, status: 'draft' },
    ]);
    await consume('timesheet', 'approved', {
      timesheetId: 's1',
      projectId: 'p1',
      weekStart: entry().weekStart,
      status: 'approved',
      entityVersion: 2,
    });
    card = await query('projects.get', actor('pm'), { projectId: 'p1' });
    expect(card.submitReady).toBe(true);
  });

  it('scopes forwarded actors, hides project existence, supports widgets and standard pagination over TCP', async () => {
    await consume('project', 'created', project('p1'));
    await consume('project', 'created', project('p2'));
    await expect(
      query('projects.get', actor('stranger'), { projectId: 'p1' }),
    ).rejects.toMatchObject({ code: 'PROJECT_NOT_FOUND', statusCode: 404 });
    await expect(query('company', actor('u1'))).rejects.toMatchObject({
      code: 'FORBIDDEN',
    });
    await expect(query('admin', actor('u1'))).rejects.toMatchObject({
      code: 'FORBIDDEN',
    });
    expect(
      (
        await query('projects.get', actor('sm', ['timesheets:read-all']), {
          projectId: 'p1',
        })
      ).projectId,
    ).toBe('p1');
    const p1 = await query('projects.list', actor('pm'), { limit: 1 });
    expect(p1.pageInfo).toMatchObject({
      limit: 1,
      hasNext: true,
      hasPrev: false,
      prevCursor: null,
    });
    const p2 = await query('projects.list', actor('pm'), {
      limit: 1,
      cursor: p1.pageInfo.nextCursor,
    });
    expect(p2.items[0].projectId).toBe('p2');
    const back = await query('projects.list', actor('pm'), {
      limit: 1,
      cursor: p2.pageInfo.prevCursor,
    });
    expect(back.items[0].projectId).toBe('p1');
    const response = await firstValueFrom(
      client.send('dashboard.me', {
        user: { sub: 'u1', iss: 'test', permissions: [] },
        widgets: 'tasksByStatus',
        requestId: randomUUID(),
      }),
    );
    expect(Object.keys(response).sort()).toEqual(['asOf', 'tasksByStatus']);
    await expect(
      firstValueFrom(
        client.send('dashboard.company', {
          user: { sub: 'u1', iss: 'test', permissions: [] },
          requestId: randomUUID(),
        }),
      ),
    ).rejects.toMatchObject({ code: 'FORBIDDEN', statusCode: 403 });
  });

  it('caches admin source RPCs, zero-fills days and invalidates users after a committed user event', async () => {
    const admin = actor('admin', ['users:read']);
    const first = await query('admin', admin);
    expect(first.users).toEqual({ active: 7, disabled: 2 });
    expect(first.activityByDay).toHaveLength(30);
    expect(first.activityByDay.at(-1).count).toBe(4);
    await query('admin', admin);
    expect(
      rpc.send.mock.calls.filter(
        (call) => call[1] === 'identity.users.countByStatus',
      ),
    ).toHaveLength(1);
    await consume('user', 'status_changed', {
      userId: 'u1',
      status: 'disabled',
      previousStatus: 'active',
      entityVersion: 2,
    });
    await query('admin', admin, { widgets: 'users' });
    expect(
      rpc.send.mock.calls.filter(
        (call) => call[1] === 'identity.users.countByStatus',
      ),
    ).toHaveLength(2);
    expect(
      rpc.send.mock.calls.filter((call) => call[1] === 'activity.countByDay'),
    ).toHaveLength(1);
    expect(
      rpc.send.mock.calls.find((call) => call[1] === 'activity.countByDay')![2],
    ).toMatchObject({
      timeZone: 'Asia/Ho_Chi_Minh',
      user: { sub: 'system:w-dashboard' },
    });
  });

  it('stages paged snapshots, keeps readers complete, replays concurrent events and prevents a second reconciler', async () => {
    await consume('project', 'created', project());
    await consume('task', 'created', task());
    let release!: () => void;
    const paused = new Promise<void>((resolve) => {
      release = resolve;
    });
    let entered!: () => void;
    const started = new Promise<void>((resolve) => {
      entered = resolve;
    });
    const calls: Row[] = [];
    const snapshots: SnapshotRpc = {
      send: async (_service, pattern, payload) => {
        calls.push({ pattern, ...payload });
        if (pattern === 'approval.requests.listPending')
          return { items: [], pageInfo: { nextCursor: null } };
        if (payload.kind === 'projects')
          return { items: [project()], pageInfo: { nextCursor: null } };
        if (payload.kind === 'tasks' && !payload.cursor) {
          entered();
          await paused;
          return { items: [task()], pageInfo: { nextCursor: 'second' } };
        }
        if (payload.kind === 'tasks')
          return {
            items: [task('t2', 1, 'done')],
            pageInfo: { nextCursor: null },
          };
        if (payload.kind === 'timeEntries')
          return { items: [entry()], pageInfo: { nextCursor: null } };
        return { items: [], pageInfo: { nextCursor: null } };
      },
    };
    const reconciling = store.reconcile(snapshots);
    await started;
    expect((await query('me', actor('u1'))).tasksByStatus.todo).toBe(1);
    const other = { send: jest.fn() };
    await store.reconcile(other);
    expect(other.send).not.toHaveBeenCalled();
    await consume('task', 'status_changed', task('t1', 3, 'done'));
    await consume('time_entry', 'updated', entry('e1', 3, 90));
    release();
    await reconciling;
    const mine = await query('me', actor('u1'));
    expect(mine.tasksByStatus).toEqual({
      todo: 0,
      in_progress: 0,
      in_review: 0,
      done: 2,
    });
    expect(mine.trend.at(-1).loggedMinutes).toBe(90);
    expect(calls.find((call) => call.cursor === 'second')).toMatchObject({
      kind: 'tasks',
      limit: 500,
      user: { sub: 'system:w-dashboard' },
    });
    // The active collection alternates, so repeat reconciliation must also remain readable.
    const again: SnapshotRpc = {
      send: async (_service, pattern, payload) => ({
        items:
          pattern === 'approval.requests.listPending'
            ? []
            : payload.kind === 'projects'
              ? [project()]
              : payload.kind === 'tasks'
                ? [task('t1', 3, 'done'), task('t2', 1, 'done')]
                : payload.kind === 'timeEntries'
                  ? [entry('e1', 3, 90)]
                  : [],
        pageInfo: { nextCursor: null },
      }),
    };
    await store.reconcile(again);
    expect((await query('me', actor('u1'))).trend.at(-1).loggedMinutes).toBe(
      90,
    );
  });

  it('leaves the previous generation readable after a failed reconciliation', async () => {
    await consume('project', 'created', project());
    const broken: SnapshotRpc = {
      send: async () => {
        throw new Error('snapshot unavailable');
      },
    };
    await expect(store.reconcile(broken)).rejects.toThrow(
      'snapshot unavailable',
    );
    expect((await query('projects.list')).items).toHaveLength(1);
    expect(
      (await store.control.findOne({ _id: 'active' }))?.runId,
    ).toBeUndefined();
  });

  it.each(['changes_requested', 'withdrawn'])('removes %s approvals from pending counts', async (action) => {
    const data = { requestId: `v2-${action}`, subject: { type: 'task', id: 'task-1' }, scope: { type: 'project', id: 'p1', label: 'Project' } };
    await store.consume({ ...event('approval_request', 'created', { ...data, status: 'pending' }), occurredAt: '2026-12-10T01:00:00Z' } as DashboardEvent);
    expect((await query('company', actor('sm', ['approvals:decide']))).pendingApprovals.total).toBe(1);
    await store.consume({ ...event('approval_request', action, data), occurredAt: '2026-12-10T01:01:00Z' } as DashboardEvent);
    expect((await query('company', actor('sm', ['approvals:decide']))).pendingApprovals.total).toBe(0);
  });

  it('preserves approval decision tombstones across reconciliation and an equal-time created delivery', async () => {
    const data = {
      requestId: 'a1',
      subject: { type: 'task', id: 't1', label: 'task' },
      scope: { projectId: 'p1' },
    };
    const timestamp = '2026-12-10T01:00:00Z';
    await store.consume({
      ...event('approval_request', 'approved', data),
      occurredAt: timestamp,
    } as DashboardEvent);
    const snapshot: SnapshotRpc = {
      send: async (_service, pattern) => ({
        items:
          pattern === 'approval.requests.listPending'
            ? [
                {
                  id: 'a1',
                  subject: data.subject,
                  scope: data.scope,
                  approvers: ['sm'],
                  createdAt: timestamp,
                },
              ]
            : [],
        pageInfo: { nextCursor: null },
      }),
    };
    await store.reconcile(snapshot);
    await store.consume({
      ...event('approval_request', 'created', data),
      occurredAt: timestamp,
    } as DashboardEvent);
    expect(
      (await query('company', actor('sm', ['approvals:decide'])))
        .pendingApprovals.total,
    ).toBe(0);
  });

  it('removes rows absent from complete snapshots and retains known hard-deletion tombstones', async () => {
    await consume('project', 'created', project());
    await consume('task', 'created', task());
    await consume('time_entry', 'created', entry('live', 1, 60));
    await consume('time_entry', 'created', entry('dead', 1, 30));
    await consume('time_entry', 'deleted', {
      ...entry('dead', 3, 0),
      deleted: true,
    });
    const snapshot: SnapshotRpc = {
      send: async (_service, _pattern, payload) => ({
        items: payload.kind === 'projects' ? [project()] : [],
        pageInfo: { nextCursor: null },
      }),
    };
    await store.reconcile(snapshot);
    await consume('time_entry', 'updated', entry('dead', 2, 90));
    const mine = await query('me', actor('u1'));
    expect(mine.tasksByStatus.todo).toBe(0);
    expect(mine.trend.at(-1).loggedMinutes).toBe(0);
  });

  it('uses indexes for project, owner, trend, budget, pending approval and day read paths', async () => {
    await consume('project', 'created', project());
    await consume('time_entry', 'created', entry());
    const filters: Row[] = [
      { generation: 'initial', kind: 'project', managerId: 'pm' },
      {
        generation: 'initial',
        kind: 'day',
        userId: 'u1',
        day: { $gte: '2026-01-01' },
      },
      {
        generation: 'initial',
        kind: 'week',
        scope: 'u:u1',
        weekStart: { $gte: '2026-01-01' },
      },
      { generation: 'initial', kind: 'project', usageRatio: { $gte: 0.8 } },
      {
        generation: 'initial',
        kind: 'approval',
        status: 'pending',
        projectId: 'p1',
      },
    ];
    for (const filter of filters) {
      const explain = await store.rows.find(filter).explain('queryPlanner');
      expect(JSON.stringify(explain.queryPlanner.winningPlan)).not.toContain(
        'COLLSCAN',
      );
    }
  });

  it('reports zero handler failures for 200 deliveries across competing consumers', async () => {
    second = await createApp();
    const failures: unknown[] = [];
    for (const instance of [app, second]) {
      const target = instance.get(EventConsumeRuntime);
      const original = target.execute.bind(target);
      jest.spyOn(target, 'execute').mockImplementation(async (...args) => {
        try {
          return await original(...args);
        } catch (error) {
          failures.push(error);
          throw error;
        }
      });
    }
    const revision = (await store.control.findOne({ _id: 'active' }))!.revision;
    await Promise.all(
      Array.from({ length: 200 }, (_, i) =>
        publish(event('task', 'created', task(`concurrent-${i}`))),
      ),
    );
    await until(
      async () =>
        (await query('me', actor('u1'), { widgets: 'tasksByStatus' }))
          .tasksByStatus.todo === 200,
      60000,
    );
    expect(failures).toEqual([]);
    expect((await store.control.findOne({ _id: 'active' }))!.revision).toBe(
      revision,
    );
    expect(await channel.get(process.env.RABBITMQ_DLQ!, { noAck: true })).toBe(
      false,
    );
  }, 65000);

  it('returns zero direct handler failures at concurrency ten without broker retries', async () => {
    const events = Array.from(
      { length: 200 },
      (_, i) => event('task', 'created', task(`direct-${i}`)) as DashboardEvent,
    );
    const results = await Promise.all(
      Array.from({ length: 10 }, async (_, worker) => {
        const outcomes = [];
        for (let i = worker; i < events.length; i += 10)
          outcomes.push(
            await store.consume(events[i]).then(
              () => null,
              (error) => error,
            ),
          );
        return outcomes;
      }),
    );
    expect(results.flat().filter(Boolean)).toEqual([]);
    expect(
      (await query('me', actor('u1'), { widgets: 'tasksByStatus' }))
        .tasksByStatus.todo,
    ).toBe(200);
  }, 65000);

  it('removes archived/deleted project task contributions, restores them, and agrees with snapshots', async () => {
    await consume('project', 'created', project());
    await consume('task', 'created', task());
    await consume('task', 'assigned', { ...task(), previousAssigneeId: null });
    expect((await query('me', actor('u1'))).tasksByStatus.todo).toBe(1);
    await consume('project', 'archived', {
      ...project('p1', 2),
      status: 'archived',
    });
    expect((await query('me', actor('u1'))).tasksByStatus.todo).toBe(0);
    expect((await query('projects.list')).items).toEqual([]);
    await consume('task', 'assignee_changed', {
      ...task('t1', 2),
      assigneeId: 'u2',
      previousAssigneeId: 'u1',
    });
    expect((await query('me', actor('u2'))).tasksByStatus.todo).toBe(0);
    const snapshot: SnapshotRpc = {
      send: async (_service, _pattern, payload) => ({
        items:
          payload.kind === 'projects'
            ? [{ ...project('p1', 2), status: 'archived' }]
            : payload.kind === 'tasks'
              ? [{ ...task('t1', 2, 'todo', 'u2'), projectStatus: 'archived' }]
              : [],
        pageInfo: { nextCursor: null },
      }),
    };
    await store.reconcile(snapshot);
    expect((await query('me', actor('u2'))).tasksByStatus.todo).toBe(0);
    await consume('project', 'restored', project('p1', 3));
    expect((await query('me', actor('u2'))).tasksByStatus.todo).toBe(1);
    await consume('project', 'deleted', { ...project('p1', 4), deleted: true });
    expect((await query('me', actor('u2'))).tasksByStatus.todo).toBe(0);
    expect((await query('projects.list')).items).toEqual([]);
  });

  it('applies bulk reassignment, member removal and manager change without equal-version double counts', async () => {
    await consume('project', 'created', project());
    await consume('task', 'created', task());
    await consume('task', 'assigned', task());
    await consume('task', 'assignee_changed', {
      ...task('t1', 2, 'in_progress', 'u2'),
      previousAssigneeId: 'u1',
    });
    await consume('project', 'member_removed', {
      ...project('p1', 2),
      memberIds: ['u2'],
      userId: 'u1',
    });
    expect((await query('me', actor('u1'))).tasksByStatus.todo).toBe(0);
    expect((await query('me', actor('u2'))).tasksByStatus.in_progress).toBe(1);
    await consume('project', 'manager_changed', {
      ...project('p1', 3),
      managerId: 'new-pm',
      previousManagerId: 'pm',
      memberIds: ['u2'],
    });
    expect((await query('projects.list', actor('pm'))).items).toEqual([]);
    expect((await query('projects.list', actor('new-pm'))).items).toHaveLength(
      1,
    );
  });

  it('returns company widget contents, active/submitted budget alerts, and the oldest twenty reviews', async () => {
    for (const [id, status] of [
      ['active', 'active'],
      ['completed', 'completed'],
      ['archived', 'archived'],
    ]) {
      await consume('project', 'created', { ...project(id), status });
      await consume('project', 'budget_changed', {
        projectId: id,
        budgetMinutes: 100,
        consumedMinutes: 90,
        reservedMinutes: 0,
        budgetSeq: 1,
      });
    }
    for (let i = 0; i < 22; i++)
      await consume('project', 'created', {
        ...project(`review-${String(i).padStart(2, '0')}`),
        status: 'submitted',
        submittedAt: new Date(Date.now() - (22 - i) * 3600000).toISOString(),
      });
    await consume('time_entry', 'created', {
      ...entry(),
      projectId: 'active',
      minutes: 120,
    });
    for (const [i, age] of [0.5, 2, 5, 9].entries())
      await store.consume({
        ...event('approval_request', 'created', {
          requestId: `approval-${i}`,
          subject: { type: i === 0 ? 'task' : 'timesheet', id: `subject-${i}` },
          scope: { projectId: 'active' },
        }),
        occurredAt: new Date(Date.now() - age * 86400000).toISOString(),
      } as DashboardEvent);
    const company = await query('company', actor('sm', ['approvals:decide']));
    expect(company.pendingApprovals.total).toBe(4);
    expect(company.pendingApprovals.byType).toEqual([
      { count: 1, type: 'task' },
      { count: 3, type: 'timesheet' },
    ]);
    expect(company.pendingApprovals.byAge.map((row: Row) => row.count)).toEqual(
      [1, 1, 1, 1],
    );
    expect(company.budgetAlerts.map((row: Row) => row.projectId)).toEqual([
      'active',
    ]);
    expect(company.awaitingReview).toHaveLength(20);
    expect(company.awaitingReview[0].projectId).toBe('review-00');
    expect(company.awaitingReview.at(-1).projectId).toBe('review-19');
    expect(company.topProjects).toEqual([
      { projectId: 'active', projectName: 'active', minutes: 120 },
    ]);
    expect(company.trend.at(-1).loggedMinutes).toBe(120);
  });

  it('keeps old rejected sheets and historical readiness after adding then deleting a new old-week entry', async () => {
    const oldWeek = addDays(entry().weekStart, -140);
    const snapshot: SnapshotRpc = {
      send: async (_service, _pattern, payload) => ({
        items:
          payload.kind === 'projects'
            ? [project()]
            : payload.kind === 'timesheets'
              ? [
                  {
                    timesheetId: 'old-sheet',
                    projectId: 'p1',
                    weekStart: oldWeek,
                    entityVersion: 1,
                    status: 'rejected',
                    hasEntries: true,
                  },
                ]
              : [],
        pageInfo: { nextCursor: null },
      }),
    };
    await store.reconcile(snapshot);
    await consume('time_entry', 'created', {
      ...entry('old-new'),
      weekStart: oldWeek,
      workDate: oldWeek,
    });
    await consume('time_entry', 'deleted', {
      ...entry('old-new', 2, 0),
      weekStart: oldWeek,
      workDate: oldWeek,
      deleted: true,
    });
    const mine = await query('me', actor('u1'), {
      widgets: 'rejectedTimesheets',
    });
    expect(mine.rejectedTimesheets).toEqual([
      {
        timesheetId: 'old-sheet',
        projectId: 'p1',
        projectName: 'p1',
        weekStart: oldWeek,
      },
    ]);
    const card = await query('projects.get', actor('pm'), { projectId: 'p1' });
    expect(card.weeksNeedingAction).toEqual([
      { weekStart: oldWeek, status: 'rejected' },
    ]);
    expect(card.readinessReasons).toContain('WEEK_NOT_APPROVED');
    await consume('project', 'member_removed', {
      ...project('p1', 2),
      memberIds: ['u2'],
      userId: 'u1',
    });
    expect(
      (await query('me', actor('u1'), { widgets: 'rejectedTimesheets' }))
        .rejectedTimesheets,
    ).toEqual([]);
  });

  it('rechecks startup success and scheduled-run keys after acquiring the reconciliation lease', async () => {
    const snapshots = {
      send: jest.fn(async () => ({
        items: [],
        pageInfo: { nextCursor: null },
      })),
    };
    await consume('project', 'created', project());
    expect(await store.needsReconciliation()).toBe(true);
    await store.reconcile(snapshots, { scheduleKey: 'night-1' });
    expect(await store.needsReconciliation()).toBe(false);
    expect(
      (await store.control.findOne({ _id: 'active' }))!.lastReconciledAt,
    ).toBeInstanceOf(Date);
    snapshots.send.mockClear();
    await store.reconcile(snapshots, { onlyUninitialized: true });
    await store.reconcile(snapshots, { scheduleKey: 'night-1' });
    expect(snapshots.send).not.toHaveBeenCalled();
  });

  it('rejects a lost lease, permits expired-lease takeover and leaves a crashed staging scope invisible', async () => {
    await consume('project', 'created', project());
    let release!: () => void;
    let entered!: () => void;
    const started = new Promise<void>((resolve) => {
      entered = resolve;
    });
    const paused = new Promise<void>((resolve) => {
      release = resolve;
    });
    const old = store.reconcile({
      send: async () => {
        entered();
        await paused;
        return { items: [], pageInfo: { nextCursor: null } };
      },
    });
    const rejected = expect(old).rejects.toThrow(/lease lost|superseded/);
    await started;
    await store.control.updateOne(
      { _id: 'lease' },
      { $set: { until: new Date(0) } },
    );
    const fresh: SnapshotRpc = {
      send: async (_service, _pattern, payload) => ({
        items: payload.kind === 'projects' ? [project()] : [],
        pageInfo: { nextCursor: null },
      }),
    };
    await store.reconcile(fresh);
    const generation = (await store.control.findOne({ _id: 'active' }))!
      .generation;
    release();
    await rejected;
    expect((await store.control.findOne({ _id: 'active' }))!.generation).toBe(
      generation,
    );
    expect((await query('projects.list')).items).toHaveLength(1);
  });

  it('bulk-loads a snapshot page and drains events that arrive after discrepancies and immediately before the swap', async () => {
    const stageBulk = jest.spyOn(store.staging, 'bulkWrite');
    const original = (store as any).discrepancies.bind(store);
    jest
      .spyOn(store as any, 'discrepancies')
      .mockImplementation(async (...args: any[]) => {
        const count = await original(...args);
        await consume('task', 'created', task('during-discrepancy'));
        return count;
      });
    const count = store.staging.countDocuments.bind(store.staging);
    let injected = false;
    jest
      .spyOn(store.staging, 'countDocuments')
      .mockImplementation(async (...args: any[]) => {
        if (!injected) {
          injected = true;
          for (let i = 0; i < 30; i++)
            await consume('task', 'created', task(`final-tail-${i}`));
        }
        return count(...args);
      });
    const snapshots: SnapshotRpc = {
      send: async (_service, _pattern, payload) => ({
        items:
          payload.kind === 'projects'
            ? [project()]
            : payload.kind === 'tasks'
              ? Array.from({ length: 200 }, (_, i) => task(`snapshot-${i}`))
              : [],
        pageInfo: { nextCursor: null },
      }),
    };
    await store.reconcile(snapshots);
    expect(stageBulk.mock.calls.some((call) => call[0].length === 200)).toBe(
      true,
    );
    expect(
      (await query('me', actor('u1'), { widgets: 'tasksByStatus' }))
        .tasksByStatus.todo,
    ).toBe(231);
    expect(await store.journal.countDocuments({ applied: false })).toBe(0);
  }, 30000);

  it('does not copy terminal approvals or known tombstones older than seven days', async () => {
    const oldDate = new Date(Date.now() - 8 * 86400000);
    await store.consume(
      event('approval_request', 'approved', {
        requestId: 'old-approval',
        subject: { type: 'task', id: 'old-task' },
      }) as DashboardEvent,
    );
    await consume('time_entry', 'deleted', {
      ...entry('old-deleted', 3, 0),
      deleted: true,
    });
    await store.rows.updateMany(
      { generation: 'initial' },
      { $set: { tombstonedAt: oldDate } },
    );
    await store.reconcile({
      send: async () => ({ items: [], pageInfo: { nextCursor: null } }),
    });
    const active = await store.control.findOne({ _id: 'active' });
    expect(
      await store.staging.countDocuments({
        generation: active!.generation,
        kind: { $in: ['entry', 'approval'] },
      }),
    ).toBe(0);
  });

  it('ages source tombstones by deletedAt while retaining recent and legacy rows plus local hard-delete tombstones', async () => {
    const old = new Date(Date.now() - 8 * 86400000).toISOString();
    const recent = new Date(Date.now() - 86400000).toISOString();
    await consume('time_entry', 'deleted', {
      ...entry('local-hard', 3, 0),
      deleted: true,
    });
    const snapshots: SnapshotRpc = {
      send: async (_service, _pattern, payload) => ({
        items:
          payload.kind === 'projects'
            ? [
                project(),
                { ...project('old-project'), deleted: true, deletedAt: old },
              ]
            : payload.kind === 'tasks'
              ? [
                  { ...task('old-task', 3), deleted: true, deletedAt: old },
                  {
                    ...task('recent-task', 3),
                    deleted: true,
                    deletedAt: recent,
                  },
                  { ...task('legacy-task', 3), deleted: true },
                ]
              : payload.kind === 'timeEntries'
                ? [
                    {
                      ...entry('old-entry', 3, 0),
                      deleted: true,
                      deletedAt: old,
                    },
                    {
                      ...entry('recent-entry', 3, 0),
                      deleted: true,
                      deletedAt: recent,
                    },
                    { ...entry('legacy-entry', 3, 0), deleted: true },
                  ]
                : [],
        pageInfo: { nextCursor: null },
      }),
    };
    await store.reconcile(snapshots);
    const active = await store.control.findOne({ _id: 'active' });
    const rows = await store.staging
      .find({ generation: active!.generation })
      .toArray();
    expect(
      rows.some((row) =>
        ['old-task', 'old-entry', 'old-project'].includes(row.rowKey),
      ),
    ).toBe(false);
    expect(
      rows.filter((row) =>
        [
          'recent-task',
          'legacy-task',
          'recent-entry',
          'legacy-entry',
          'local-hard',
        ].includes(row.rowKey),
      ),
    ).toHaveLength(5);
    expect(
      rows.find((row) => row.rowKey === 'recent-entry')!.tombstonedAt,
    ).toEqual(new Date(recent));
    await consume('time_entry', 'created', entry('legacy-entry', 1, 100));
    expect((await query('me', actor('u1'))).trend.at(-1).loggedMinutes).toBe(0);
  });

  it('reconciles 3500 entries with the configured long socket timeout and clears abandoned scopes before pulling', async () => {
    expect((connection.getClient() as any).options.socketTimeoutMS).toBe(
      resolveDashboardConfig().mongoSocketTimeoutMs,
    );
    expect(resolveDashboardConfig().mongoSocketTimeoutMs).toBe(600000);
    await consume('project', 'created', project());
    await store.rows.insertOne(
      DashboardMapper.entity('abandoned-a', 'entry', 'stale-a', { minutes: 1 }),
    );
    await store.staging.insertOne(
      DashboardMapper.entity('abandoned-b', 'entry', 'stale-b', { minutes: 1 }),
    );
    await store.control.insertOne({
      _id: 'ranking:abandoned-a',
      week: '2000-01-03',
    });
    const entries = Array.from({ length: 3500 }, (_, i) => ({
      ...entry(`large-entry-${i}`, 1, 15, `large-user-${i % 60}`),
      workDate: addDays(entry().weekStart, i % 7),
    }));
    const calls: Row[] = [];
    const source: SnapshotRpc = {
      send: async (_service, pattern, payload) => {
        calls.push(payload);
        if (payload.kind === 'projects') {
          expect(
            await store.rows.countDocuments({ generation: 'abandoned-a' }),
          ).toBe(0);
          expect(
            await store.staging.countDocuments({ generation: 'abandoned-b' }),
          ).toBe(0);
          expect(
            await store.rows.countDocuments({
              generation: 'initial',
              kind: 'project',
            }),
          ).toBe(1);
        }
        const all =
          pattern === 'approval.requests.listPending'
            ? []
            : payload.kind === 'projects'
              ? [project()]
              : payload.kind === 'tasks'
                ? Array.from({ length: 60 }, (_, i) =>
                    task(`large-task-${i}`, 1, 'todo', `large-user-${i}`),
                  )
                : payload.kind === 'timeEntries'
                  ? entries
                  : [];
        const offset = Number(payload.cursor ?? 0);
        return {
          items: all.slice(offset, offset + payload.limit),
          pageInfo: {
            nextCursor:
              offset + payload.limit < all.length
                ? String(offset + payload.limit)
                : null,
          },
        };
      },
    };
    await store.reconcile(source);
    expect(calls.filter((call) => call.kind === 'timeEntries')).toHaveLength(7);
    const active = await store.control.findOne({ _id: 'active' });
    expect(active!.lastReconciledAt).toBeInstanceOf(Date);
    expect(
      await store.staging.countDocuments({ generation: active!.generation }),
    ).toBeGreaterThan(3500);
    expect(
      await store.control.findOne({ _id: 'ranking:abandoned-a' }),
    ).toBeNull();
    const company = await query('company', actor('sm', ['approvals:decide']), {
      widgets: 'topProjects,trend',
    });
    expect(company.topProjects).toEqual([
      { projectId: 'p1', projectName: 'p1', minutes: 52500 },
    ]);
    expect(company.trend.at(-1).loggedMinutes).toBe(52500);
  }, 30000);

  it('starts rejected-sheet queries from indexed user projects rather than company rejected history', async () => {
    const projects = Array.from({ length: 2000 }, (_, i) =>
      DashboardMapper.entity('initial', 'project', `scope-project-${i}`, {
        ...project(`scope-project-${i}`),
        memberIds: i === 0 ? ['u1'] : ['unrelated-user'],
        managerId: i === 1 ? 'u1' : 'unrelated-pm',
      }),
    );
    const sheets = Array.from({ length: 2000 }, (_, i) =>
      DashboardMapper.entity(
        'initial',
        'timesheet',
        `scope-project-${i}:${entry().weekStart}`,
        {
          timesheetId: `scope-sheet-${i}`,
          projectId: `scope-project-${i}`,
          weekStart: entry().weekStart,
          status: 'rejected',
          entityVersion: 1,
          hasEntries: true,
        },
      ),
    );
    await store.rows.insertMany([...projects, ...sheets]);
    const aggregate = jest.spyOn(store.rows, 'aggregate');
    const mine = await query('me', actor('u1'), {
      widgets: 'rejectedTimesheets',
    });
    expect(
      mine.rejectedTimesheets.map((row: Row) => row.timesheetId).sort(),
    ).toEqual(['scope-sheet-0', 'scope-sheet-1']);
    const pipeline = aggregate.mock.calls[0][0];
    aggregate.mockRestore();
    const explain = await store.rows
      .aggregate(pipeline)
      .explain('executionStats');
    expect(JSON.stringify(explain)).not.toContain('COLLSCAN');
    const cursor = explain.stages.find((stage: Row) => stage.$cursor).$cursor;
    expect(cursor.executionStats.totalDocsExamined).toBeLessThanOrEqual(2);
    const joined = explain.stages.find((stage: Row) => stage.$lookup);
    expect(joined.totalDocsExamined).toBeLessThanOrEqual(2);
  });

  it('serves top projects from ten ranked rows without repeating the weekly aggregation', async () => {
    const current = entry().weekStart;
    await store.rows.insertMany(
      Array.from({ length: 1000 }, (_, i) =>
        DashboardMapper.entity(
          'initial',
          'project',
          `rank-project-${i}`,
          project(`rank-project-${i}`),
        ),
      ),
    );
    const weeks = Array.from({ length: 12000 }, (_, i) => {
      const projectId = `rank-project-${Math.floor(i / 12)}`;
      const week = addDays(current, -7 * (i % 12));
      return DashboardMapper.entity(
        'initial',
        'week',
        `p:${projectId}:${week}`,
        {
          projectId,
          scope: `p:${projectId}`,
          scopeType: 'p',
          weekStart: week,
          loggedMinutes: Math.floor(i / 12) + 1,
          approvedMinutes: 0,
        },
      );
    });
    await store.rows.insertMany(weeks);
    const sm = actor('sm', ['approvals:decide']);
    const first = await query('company', sm, { widgets: 'topProjects' });
    expect(first.topProjects[0]).toEqual({
      projectId: 'rank-project-999',
      projectName: 'rank-project-999',
      minutes: 12000,
    });
    const aggregate = jest.spyOn(store.rows, 'aggregate');
    expect(
      (await query('company', sm, { widgets: 'topProjects' })).topProjects,
    ).toEqual(first.topProjects);
    expect(aggregate).not.toHaveBeenCalled();
    aggregate.mockRestore();
    const plan = await store.rows
      .find({
        generation: 'initial',
        kind: 'projectTotal',
        rankingWeek: current,
        deleted: false,
        minutes: { $gt: 0 },
      })
      .sort({ minutes: -1, projectId: 1 })
      .limit(10)
      .explain('executionStats');
    expect(JSON.stringify(plan.queryPlanner.winningPlan)).not.toContain(
      'COLLSCAN',
    );
    expect(plan.executionStats.totalDocsExamined).toBe(10);
    expect(plan.executionStats.totalKeysExamined).toBeLessThanOrEqual(11);
  }, 30000);

  it('rolls quiet projects out of the twelve-week ranking and keeps later entry deltas correct', async () => {
    const current = entry().weekStart;
    const edge = addDays(current, -77);
    await consume('project', 'created', project());
    await consume('project', 'created', project('p2'));
    await consume('time_entry', 'created', {
      ...entry('edge', 1, 100),
      workDate: edge,
      weekStart: edge,
    });
    await consume('time_entry', 'created', {
      ...entry('now', 1, 50),
      projectId: 'p2',
    });
    expect(
      (
        await query('company', actor('sm', ['approvals:decide']), {
          widgets: 'topProjects',
        })
      ).topProjects[0].projectId,
    ).toBe('p1');
    await store.prepareProjectRanking(addDays(current, 7));
    await consume('time_entry', 'updated', {
      ...entry('edge', 2, 200),
      workDate: edge,
      weekStart: edge,
    });
    await consume('time_entry', 'updated', {
      ...entry('now', 2, 100),
      projectId: 'p2',
    });
    expect(
      await store.rows.findOne({
        generation: 'initial',
        kind: 'projectTotal',
        projectId: 'p1',
      }),
    ).toBeNull();
    expect(
      await store.rows.findOne({
        generation: 'initial',
        kind: 'projectTotal',
        projectId: 'p2',
      }),
    ).toMatchObject({ minutes: 100 });
    const company = await query('company', actor('sm', ['approvals:decide']), {
      widgets: 'topProjects',
    });
    expect(company.topProjects.map((row: Row) => row.minutes)).toEqual([
      200, 100,
    ]);
  });

  const type = (typeId: string, version = 1, name = typeId): Row => ({
    typeId,
    code: typeId.toUpperCase(),
    name,
    color: 'brand',
    icon: 'folder',
    active: true,
    entityVersion: version,
  });
  const byType = async () => {
    const { projectsByType, tasksByType } = await query(
      'company',
      actor('sm', ['approvals:decide']),
      { widgets: 'projectsByType,tasksByType' },
    );
    return { projectsByType, tasksByType };
  };
  const projects = (typeId: string | null, name: string | null, count = 1) => ({
    typeId,
    name,
    color: name && 'brand',
    count,
  });
  const tasks = (typeId: string | null, name: string | null, counts: Row) => ({
    typeId,
    name,
    color: name && 'brand',
    todo: 0,
    in_progress: 0,
    in_review: 0,
    done: 0,
    ...counts,
  });

  it('counts projects and tasks by type through retypes, renames, deactivation and archival', async () => {
    // A budget fact before the project exists must not disturb the counters.
    await consume('project', 'budget_changed', {
      projectId: 'p1',
      budgetSeq: 1,
      budgetMinutes: null,
      consumedMinutes: 0,
      reservedMinutes: 0,
    });
    await consume('project', 'created', project());
    await consume('task', 'created', task());
    expect(await byType()).toEqual({
      projectsByType: [projects(null, null)],
      tasksByType: [tasks(null, null, { todo: 1 })],
    });
    await consume('project_type', 'created', type('pt', 1, 'Internal'));
    await consume('task_type', 'created', type('tt', 1, 'Bug'));
    await consume('project', 'updated', { ...project('p1', 2), typeId: 'pt' });
    await publish(
      event('task', 'type_changed', {
        ...task('t1', 2, 'done'),
        typeId: 'tt',
        previousTypeId: null,
      }),
    );
    await until(async () => (await byType()).tasksByType[0]?.typeId === 'tt');
    await consume('project_type', 'updated', type('pt', 3, 'Client'));
    await consume('project_type', 'updated', type('pt', 2, 'Stale'));
    await consume('task_type', 'deactivated', {
      ...type('tt', 2, 'Defect'),
      active: false,
    });
    const typed = {
      projectsByType: [projects('pt', 'Client')],
      tasksByType: [tasks('tt', 'Defect', { done: 1 })],
    };
    expect(await byType()).toEqual(typed);
    await consume('project', 'archived', {
      ...project('p1', 3),
      status: 'archived',
    });
    expect(await byType()).toEqual({ projectsByType: [], tasksByType: [] });
    await consume('project', 'restored', project('p1', 4));
    expect(await byType()).toEqual(typed);
    await consume('project', 'deleted', project('p1', 5));
    expect(await byType()).toEqual({ projectsByType: [], tasksByType: [] });
    for (const filter of [
      { kind: 'typeCount', scope: 'p' },
      { kind: 'taskType', rowKey: { $in: ['tt'] } },
    ]) {
      const explain = await store.rows
        .find({ generation: 'initial', ...filter })
        .explain('queryPlanner');
      expect(JSON.stringify(explain.queryPlanner.winningPlan)).not.toContain(
        'COLLSCAN',
      );
    }
  });

  it('rebuilds types and per-type counters from reconciliation and keeps applying deltas', async () => {
    const catalog = (id: string, name: string) => {
      const { typeId, entityVersion, ...rest } = type(id, 2, name);
      return { id: typeId, version: entityVersion, ...rest };
    };
    await store.reconcile({
      send: async (_service, pattern, payload) => {
        if (pattern === 'resource.projectTypes.list')
          return { items: [catalog('pt', 'Client')] };
        if (pattern === 'resource.taskTypes.list')
          return { items: [catalog('tt', 'Bug')] };
        const items =
          payload.kind === 'projects'
            ? [
                { ...project('p1'), typeId: 'pt' },
                project('p2'),
                { ...project('p3'), typeId: 'pt', status: 'archived' },
              ]
            : payload.kind === 'tasks'
              ? [
                  { ...task('t1'), typeId: 'tt' },
                  task('t2', 1, 'done'),
                  { ...task('t3'), projectId: 'p3', typeId: 'tt' },
                ]
              : [];
        return { items, pageInfo: { nextCursor: null } };
      },
    });
    await consume('project_type', 'updated', type('pt', 1, 'Stale'));
    expect(await byType()).toEqual({
      projectsByType: [projects('pt', 'Client'), projects(null, null)],
      tasksByType: [
        tasks('tt', 'Bug', { todo: 1 }),
        tasks(null, null, { done: 1 }),
      ],
    });
    await consume('project', 'updated', { ...project('p2', 2), typeId: 'pt' });
    await consume('task', 'status_changed', {
      ...task('t2', 2, 'done'),
      typeId: 'tt',
    });
    expect(await byType()).toEqual({
      projectsByType: [projects('pt', 'Client', 2)],
      tasksByType: [tasks('tt', 'Bug', { todo: 1, done: 1 })],
    });
  });

  it.each([undefined, 1])(
    'rebuilds an initialised model at startup once with stored version %s',
    async (readModelVersion) => {
      let release!: () => void;
      const paused = new Promise<void>((resolve) => {
        release = resolve;
      });
      let entered!: () => void;
      const started = new Promise<void>((resolve) => {
        entered = resolve;
      });
      const snapshots = {
        send: jest.fn(
          async (_service: string, pattern: string, payload: Row) => {
            if (payload.kind === 'projects') {
              entered();
              await paused;
            }
            return {
              items:
                pattern === 'resource.projectTypes.list'
                  ? [{ id: 'pt', version: 1, name: 'Client', color: 'brand' }]
                  : pattern === 'resource.taskTypes.list'
                    ? [{ id: 'tt', version: 1, name: 'Bug', color: 'brand' }]
                    : payload.kind === 'projects'
                      ? [{ ...project('p1'), typeId: 'pt' }, project('p2')]
                      : payload.kind === 'tasks'
                        ? [{ ...task(), typeId: 'tt' }, task('t2', 1, 'done')]
                        : [],
              pageInfo: { nextCursor: null },
            };
          },
        ),
      };
      // The state an upgrade finds: reconciled entities, but no type counters.
      await consume('project', 'created', { ...project(), typeId: 'pt' });
      await consume('project', 'created', project('p2'));
      await consume('task', 'created', { ...task(), typeId: 'tt' });
      await consume('task', 'created', task('t2', 1, 'done'));
      await store.rows.deleteMany({ kind: 'typeCount' });
      await store.control.updateOne(
        { _id: 'active' },
        {
          $set: {
            lastReconciledAt: new Date(),
            ...(readModelVersion === undefined ? {} : { readModelVersion }),
          },
        },
      );
      expect(await byType()).toEqual({ projectsByType: [], tasksByType: [] });
      second = await createApp();
      const otherStore = second.get<MongoDashboardStore>(DASHBOARD_STORE);
      const otherReconcile = jest.spyOn(otherStore, 'reconcile');
      const start = (target = store) => {
        const reconciler = new DashboardReconciler(target, snapshots, {
          ...resolveDashboardConfig(),
          reconcileEnabled: true,
        });
        reconciler.onApplicationBootstrap();
        return reconciler;
      };
      const first = start();
      let competing: DashboardReconciler | undefined;
      try {
        await started;
        competing = start(otherStore);
        await until(async () => otherReconcile.mock.calls.length > 0);
        // Readers retain the old generation while both consumers continue working.
        expect((await query('me', actor('u1'))).tasksByStatus).toEqual({
          todo: 1,
          in_progress: 0,
          in_review: 0,
          done: 1,
        });
        await otherStore.consume(
          event('task', 'status_changed', {
            ...task('t1', 2, 'done'),
            typeId: 'tt',
          }) as DashboardEvent,
        );
        expect(
          (await store.control.findOne({ _id: 'active' }))!.generation,
        ).toBe('initial');
        release();
        await until(async () => !(await store.needsReconciliation()));
        await until(async () => {
          const lease = await store.control.findOne({ _id: 'lease' });
          return lease!.until.getTime() <= Date.now();
        });
        expect(await byType()).toEqual({
          projectsByType: [projects('pt', 'Client'), projects(null, null)],
          tasksByType: [
            tasks('tt', 'Bug', { done: 1 }),
            tasks(null, null, { done: 1 }),
          ],
        });
        expect(
          snapshots.send.mock.calls.filter(
            ([, , payload]) => payload.kind === 'projects',
          ),
        ).toHaveLength(1);
        const active = await store.control.findOne({ _id: 'active' });
        expect(active!.readModelVersion).toBe(2);
        snapshots.send.mockClear();
        // Cover the post-lease guard as well as the reconciler's preflight check.
        await otherStore.reconcile(snapshots, { onlyUninitialized: true });
        const needs = jest.spyOn(store, 'needsReconciliation');
        const again = start();
        try {
          await until(async () => needs.mock.calls.length >= 2);
          expect(snapshots.send).not.toHaveBeenCalled();
          expect(
            (await store.control.findOne({ _id: 'active' }))!.generation,
          ).toBe(active!.generation);
        } finally {
          again.onModuleDestroy();
          needs.mockRestore();
        }
      } finally {
        release();
        first.onModuleDestroy();
        competing?.onModuleDestroy();
        otherReconcile.mockRestore();
      }
    },
  );

  it('never drives a type counter below zero on stale, duplicate or uncounted removals', async () => {
    const counters = async () =>
      (await store.rows.find({ kind: 'typeCount' }).toArray()).flatMap((row) =>
        ['count', 'todo'].flatMap((field) => row[field] ?? []),
      );
    await consume('project', 'created', project());
    await consume('task', 'created', task());
    const removeTask = event(
      'task',
      'deleted',
      task('t1', 3),
    ) as DashboardEvent;
    await store.consume(removeTask);
    await store.consume(removeTask);
    await consume('task', 'deleted', task('t1', 2));
    await consume('project', 'deleted', project('p1', 3));
    await consume('project', 'deleted', project('p1', 3));
    await consume('project', 'deleted', project('p1', 2));
    expect(await counters()).toEqual([0, 0]);

    // Entities counted before the counters existed, then removed.
    await consume('project', 'created', project('p2'));
    await consume('task', 'created', { ...task('t2'), projectId: 'p2' });
    await store.rows.deleteMany({ kind: 'typeCount' });
    const warn = jest.spyOn(Logger.prototype, 'warn');
    await consume('task', 'deleted', { ...task('t2', 2), projectId: 'p2' });
    await consume('project', 'deleted', project('p2', 2));
    expect(await counters()).toEqual([0, 0]);
    expect(warn).toHaveBeenCalledWith(
      expect.stringContaining('clamped at zero'),
    );
    warn.mockRestore();
    expect(await byType()).toEqual({ projectsByType: [], tasksByType: [] });
  });
});
