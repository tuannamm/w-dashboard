import { Entity, Field, MongoDBRepository } from '@lib-infrastructure/database';
import { Schema } from 'mongoose';
import type { Row } from '../../domain/dashboard';

export const ROW_INDEXES = [
  {
    fields: { generation: 1, kind: 1, rowKey: 1 },
    options: { unique: true, name: 'dashboard_identity' },
  },
  {
    fields: { generation: 1, kind: 1, projectId: 1, weekStart: 1 },
    options: { name: 'dashboard_project_week' },
  },
  {
    fields: { generation: 1, kind: 1, userId: 1, weekStart: 1 },
    options: { name: 'dashboard_user_week' },
  },
  {
    fields: { generation: 1, kind: 1, scope: 1, weekStart: 1 },
    options: { name: 'dashboard_scope_week' },
  },
  {
    fields: { generation: 1, kind: 1, userId: 1, day: 1 },
    options: { name: 'dashboard_user_day' },
  },
  {
    fields: {
      generation: 1,
      kind: 1,
      scopeType: 1,
      weekStart: 1,
      projectId: 1,
    },
    options: { name: 'dashboard_project_trend' },
  },
  {
    fields: { generation: 1, kind: 1, projectId: 1, status: 1 },
    options: { name: 'dashboard_project_approval' },
  },
  {
    fields: { generation: 1, kind: 1, managerId: 1, projectId: 1 },
    options: { name: 'dashboard_manager_projects' },
  },
  {
    fields: { generation: 1, kind: 1, memberIds: 1, projectId: 1 },
    options: { name: 'dashboard_member_projects' },
  },
  {
    fields: {
      generation: 1,
      kind: 1,
      rankingWeek: 1,
      deleted: 1,
      minutes: -1,
      projectId: 1,
    },
    options: { name: 'dashboard_project_ranking' },
  },
  {
    fields: { generation: 1, kind: 1, status: 1, submittedAt: 1, projectId: 1 },
    options: { name: 'dashboard_status' },
  },
  {
    fields: { generation: 1, kind: 1, status: 1, usageRatio: -1 },
    options: { name: 'dashboard_budget' },
  },
  {
    fields: { expiresAt: 1 },
    options: { expireAfterSeconds: 0, name: 'dashboard_generation_ttl' },
  },
] as const;

@Entity({
  versionKey: false,
  strict: false,
  autoIndex: false,
  indexes: ROW_INDEXES as any,
})
export class DashboardPersistenceEntity {
  @Field({ type: String, required: true }) _id!: string;
  @Field({ type: String, required: true }) generation!: string;
  @Field({ type: String, required: true }) kind!: string;
  @Field({ type: String, required: true }) rowKey!: string;
  @Field({ type: Schema.Types.Mixed }) data?: Row;
}
export class DashboardStorage extends MongoDBRepository<DashboardPersistenceEntity> {
  readonly entity = DashboardPersistenceEntity;
  getModel() {
    return this.model;
  }
}

export const DashboardMapper = {
  entity(generation: string, kind: string, key: string, row: Row): Row {
    return {
      ...row,
      _id: JSON.stringify([generation, kind, key]),
      generation,
      kind,
      rowKey: key,
    };
  },
  domain(row: Row): Row {
    const state = { ...row };
    for (const field of ['_id', 'generation', 'kind', 'rowKey', 'expiresAt'])
      delete state[field];
    return state;
  },
};
