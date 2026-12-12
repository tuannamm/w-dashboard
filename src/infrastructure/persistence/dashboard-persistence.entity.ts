import { Entity, Field, MongoDBRepository } from '@lib-infrastructure/database';
import { Schema } from 'mongoose';
import type { Row } from '../../domain/dashboard';

@Entity({
  versionKey: false,
  strict: false,
  autoIndex: false,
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
