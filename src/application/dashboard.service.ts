import { Inject, Injectable } from '@nestjs/common';
import {
  DASHBOARD_STORE,
  type Actor,
  type DashboardStore,
} from './ports/dashboard.port';
import {
  validDashboardEvent,
  type DashboardEvent,
  type Row,
} from '../domain/dashboard';
import { NonRetryableError } from '@lib-infrastructure/rabbitmq';
import { DashboardQueries } from './dashboard-queries';

@Injectable()
export class DashboardService {
  constructor(
    @Inject(DASHBOARD_STORE) private readonly store: DashboardStore,
    private readonly queries: DashboardQueries,
  ) {}
  consume(event: DashboardEvent): Promise<void> {
    if (!validDashboardEvent(event))
      throw new NonRetryableError('invalid-data');
    return this.store.consume(event);
  }
  query(kind: string, actor: Actor, input: Row): Promise<Row> {
    return this.queries.query(kind, actor, input);
  }
}
