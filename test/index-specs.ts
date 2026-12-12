import type { TestIndexSpec } from '@lib-infrastructure/jest-preset/test-infra';

/**
 * Indexes the dashboard suites rely on (unique row identity, read-path plans, TTL). The service
 * creates none at runtime; production gets them from w-index-generator.
 */
const ROW_INDEXES = [
  {
    keys: {
      generation: 1,
      kind: 1,
      rowKey: 1
    },
    options: {
      unique: true,
      name: 'dashboard_identity'
    }
  },
  {
    keys: {
      generation: 1,
      kind: 1,
      projectId: 1,
      weekStart: 1
    },
    options: {
      name: 'dashboard_project_week'
    }
  },
  {
    keys: {
      generation: 1,
      kind: 1,
      userId: 1,
      weekStart: 1
    },
    options: {
      name: 'dashboard_user_week'
    }
  },
  {
    keys: {
      generation: 1,
      kind: 1,
      scope: 1,
      weekStart: 1
    },
    options: {
      name: 'dashboard_scope_week'
    }
  },
  {
    keys: {
      generation: 1,
      kind: 1,
      userId: 1,
      day: 1
    },
    options: {
      name: 'dashboard_user_day'
    }
  },
  {
    keys: {
      generation: 1,
      kind: 1,
      scopeType: 1,
      weekStart: 1,
      projectId: 1
    },
    options: {
      name: 'dashboard_project_trend'
    }
  },
  {
    keys: {
      generation: 1,
      kind: 1,
      projectId: 1,
      status: 1
    },
    options: {
      name: 'dashboard_project_approval'
    }
  },
  {
    keys: {
      generation: 1,
      kind: 1,
      managerId: 1,
      projectId: 1
    },
    options: {
      name: 'dashboard_manager_projects'
    }
  },
  {
    keys: {
      generation: 1,
      kind: 1,
      memberIds: 1,
      projectId: 1
    },
    options: {
      name: 'dashboard_member_projects'
    }
  },
  {
    keys: {
      generation: 1,
      kind: 1,
      rankingWeek: 1,
      deleted: 1,
      minutes: -1,
      projectId: 1
    },
    options: {
      name: 'dashboard_project_ranking'
    }
  },
  {
    keys: {
      generation: 1,
      kind: 1,
      status: 1,
      submittedAt: 1,
      projectId: 1
    },
    options: {
      name: 'dashboard_status'
    }
  },
  {
    keys: {
      generation: 1,
      kind: 1,
      status: 1,
      usageRatio: -1
    },
    options: {
      name: 'dashboard_budget'
    }
  },
  {
    keys: {
      expiresAt: 1
    },
    options: {
      expireAfterSeconds: 0,
      name: 'dashboard_generation_ttl'
    }
  }
] as const;

export function dashboardTestIndexes(collections: {
  rows: string;
  staging: string;
  journal: string;
}): TestIndexSpec[] {
  return [
    ...[collections.rows, collections.staging].flatMap((collection) =>
      ROW_INDEXES.map((index) => ({ collection, keys: index.keys, options: { ...index.options } })),
    ),
    {
      collection: collections.journal,
      keys: { runId: 1, applied: 1, _id: 1 },
      options: { name: 'dashboard_journal_pending' },
    },
    {
      collection: collections.journal,
      keys: { expiresAt: 1 },
      options: { expireAfterSeconds: 0, name: 'dashboard_journal_ttl' },
    },
  ];
}
