import type { DashboardEvent, Row } from '../../domain/dashboard';

export const DASHBOARD_STORE = Symbol('DASHBOARD_STORE');
export const DASHBOARD_SIGNAL = Symbol('DASHBOARD_SIGNAL');
export const DASHBOARD_RPC = Symbol('DASHBOARD_RPC');
export interface Actor {
  userId: string;
  permissions: ReadonlySet<string>;
}
export interface DashboardStore {
  consume(event: DashboardEvent): Promise<void>;
  query(kind: string, actor: Actor, input: Row): Promise<Row>;
  reconcile(
    pull: SnapshotRpc,
    options?: { scheduleKey?: string; onlyUninitialized?: boolean },
  ): Promise<void>;
  isEmpty(): Promise<boolean>;
  needsReconciliation(): Promise<boolean>;
}
export interface DashboardReadContext {
  generation: string;
  collectionName: string;
  one(kind: string, key: string): Promise<Row | null>;
  find(
    kind: string,
    filter?: Row,
    options?: { sort?: Row; limit?: number },
  ): Promise<Row[]>;
  count(kind: string, filter?: Row): Promise<number>;
  aggregate(pipeline: Row[]): Promise<Row[]>;
}
export interface DashboardReadPort {
  prepareProjectRanking(week: string): Promise<void>;
  userRevision(): Promise<number>;
  withSnapshot<T>(
    run: (reader: DashboardReadContext) => Promise<T>,
  ): Promise<T>;
}
export interface DashboardSignal {
  changed(event: DashboardEvent, project?: Row): void;
}
export interface SnapshotRpc {
  send(service: string, pattern: string, payload: Row): Promise<any>;
}
