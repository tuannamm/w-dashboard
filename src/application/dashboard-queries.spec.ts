import { DashboardQueries } from './dashboard-queries';
import { resolveDashboardConfig } from '../bootstrap/config';
import type { DashboardReadPort } from './ports/dashboard.port';

describe('dashboard query composition', () => {
  const actor = {
    userId: 'sm',
    permissions: new Set(['approvals:decide', 'users:read']),
  };
  const setup = () => {
    const reader = {
      generation: 'g',
      collectionName: 'dashboard_rows',
      find: jest.fn(async () => []),
      one: jest.fn(async () => null),
      count: jest.fn(async () => 0),
      aggregate: jest.fn(async () => [{ byType: [], byAge: [] }]),
    };
    const read = {
      prepareProjectRanking: jest.fn(async () => undefined),
      userRevision: async () => 0,
      withSnapshot: jest.fn(async (run) => run(reader)),
    } as DashboardReadPort;
    const rpc = { send: jest.fn(async () => ({ active: 3, disabled: 1 })) };
    return {
      reader,
      read,
      rpc,
      queries: new DashboardQueries(read, resolveDashboardConfig({}), rpc),
    };
  };
  it.each([
    'pendingApprovals',
    'budgetAlerts',
    'awaitingReview',
    'trend',
    'topProjects',
    'projectsByType',
    'tasksByType',
  ])('only reads the requested company widget %s', async (widget) => {
    const { queries, reader } = setup();
    const result = await queries.query('company', actor, { widgets: widget });
    expect(Object.keys(result).sort()).toEqual(['asOf', widget].sort());
    expect(reader.one).not.toHaveBeenCalled();
    expect(reader.count).not.toHaveBeenCalled();
    expect(reader.aggregate).toHaveBeenCalledTimes(
      widget === 'pendingApprovals' ? 1 : 0,
    );
    expect(reader.find).toHaveBeenCalledTimes(
      widget === 'pendingApprovals'
        ? 0
        : widget === 'topProjects' || widget.endsWith('ByType')
          ? 2
          : 1,
    );
    if (widget === 'awaitingReview')
      expect(reader.find).toHaveBeenCalledWith('project', expect.anything(), {
        sort: { submittedAt: 1, projectId: 1 },
        limit: 20,
      });
  });
  it('checks permissions before accessing a read model or a source RPC', async () => {
    const { queries, read, rpc } = setup();
    await expect(
      queries.query(
        'company',
        { userId: 'member', permissions: new Set() },
        {},
      ),
    ).rejects.toMatchObject({ code: 'FORBIDDEN' });
    expect(read.withSnapshot).not.toHaveBeenCalled();
    expect(rpc.send).not.toHaveBeenCalled();
  });
  it('keeps the users widget available when activity fails on an unfiltered admin request', async () => {
    const { queries, rpc } = setup();
    rpc.send.mockImplementation(async (_service?: string, pattern?: string) => {
      if (pattern === 'activity.countByDay') throw new Error('offline');
      return { active: 3, disabled: 1 };
    });
    const result = await queries.query('admin', actor, {});
    expect(result.users).toEqual({ active: 3, disabled: 1 });
    expect(result.activityByDay).toBeNull();
    expect(result.errors).toEqual({
      activityByDay: { code: 'DEPENDENCY_UNAVAILABLE' },
    });
  });
});
