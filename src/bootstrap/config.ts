import { parseCron } from '../domain/reconcile-schedule';
export const DASHBOARD_CONFIG = Symbol('DASHBOARD_CONFIG');
export interface DashboardConfig {
  rowsCollection: string;
  stagingCollection: string;
  controlCollection: string;
  journalCollection: string;
  rabbitmqQueue: string;
  rabbitmqExchange: string;
  warnRatio: number;
  reconcileCron: string;
  reconcileEnabled: boolean;
  leaseMs: number;
  registryUrl: string;
  resourceService: string;
  identityService: string;
  approvalService: string;
  activityService: string;
  authorizationService: string;
  permissionPattern: string;
  centrifugoApiUrl: string;
  centrifugoApiKey: string;
  channelPrefix: string;
  debounceMs: number;
  timeZone: string;
  mongoSocketTimeoutMs: number;
}
export function resolveDashboardConfig(
  env: Record<string, string | undefined> = process.env,
): DashboardConfig {
  const string = (key: string, fallback: string) => {
    const value = (env[key] ?? fallback).trim();
    if (!value) throw new Error(`${key} must be non-empty`);
    return value;
  };
  const number = (key: string, fallback: number, min: number, max: number) => {
    const value = Number(string(key, String(fallback)));
    if (!Number.isFinite(value) || value < min || value > max)
      throw new Error(`${key} is out of range`);
    return value;
  };
  const reconcileCron = string('DASHBOARD_RECONCILE_CRON', '0 2 * * *');
  parseCron(reconcileCron);
  const channelPrefix = string('CENTRIFUGO_CHANNEL_PREFIX', '#');
  const timeZone = string('DASHBOARD_TIMEZONE', 'Asia/Ho_Chi_Minh');
  const mongoSocketTimeoutMs = number(
    'DASHBOARD_MONGODB_SOCKET_TIMEOUT_MS',
    600000,
    1000,
    3600000,
  );
  if (!Number.isSafeInteger(mongoSocketTimeoutMs))
    throw new Error('DASHBOARD_MONGODB_SOCKET_TIMEOUT_MS must be an integer');
  new Intl.DateTimeFormat('en', { timeZone }).format();
  if (!/^(?:[a-zA-Z0-9_-]+:)?#$/.test(channelPrefix))
    throw new Error('Invalid CENTRIFUGO_CHANNEL_PREFIX');
  return {
    rowsCollection: string('DASHBOARD_ROWS_COLLECTION', 'dashboard_rows'),
    stagingCollection: string(
      'DASHBOARD_STAGING_COLLECTION',
      'dashboard_staging',
    ),
    controlCollection: string(
      'DASHBOARD_CONTROL_COLLECTION',
      'dashboard_control',
    ),
    journalCollection: string(
      'DASHBOARD_JOURNAL_COLLECTION',
      'dashboard_journal',
    ),
    rabbitmqQueue: string('RABBITMQ_QUEUE', 'w-dashboard'),
    rabbitmqExchange: string('RABBITMQ_EXCHANGE', 'pm.events'),
    warnRatio: number('DASHBOARD_BUDGET_WARN_RATIO', 0.8, 0, 1),
    reconcileCron,
    reconcileEnabled: env.DASHBOARD_RECONCILE_ENABLED !== 'false',
    leaseMs: number('DASHBOARD_RECONCILE_LEASE_MS', 120000, 1000, 3600000),
    registryUrl: string('REGISTRY_URL', 'http://localhost:8500'),
    resourceService: string(
      'DASHBOARD_RESOURCE_SERVICE',
      'w-resource-management',
    ),
    identityService: string('DASHBOARD_IDENTITY_SERVICE', 'w-identity'),
    approvalService: string('DASHBOARD_APPROVAL_SERVICE', 'w-manage-approval'),
    activityService: string('DASHBOARD_ACTIVITY_SERVICE', 'w-activity-log'),
    authorizationService: string('AUTHORIZATION_SERVICE', 'w-authorization'),
    permissionPattern: string(
      'PERMISSION_LIST_PATTERN',
      'authorization.users.listByPermission',
    ),
    centrifugoApiUrl: env.CENTRIFUGO_API_URL?.trim() ?? '',
    centrifugoApiKey: env.CENTRIFUGO_API_KEY?.trim() ?? '',
    channelPrefix,
    debounceMs: number('DASHBOARD_REALTIME_DEBOUNCE_MS', 2000, 1, 60000),
    timeZone,
    mongoSocketTimeoutMs,
  };
}
