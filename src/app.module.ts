import { Global, Module, type DynamicModule } from '@nestjs/common';
import { ConfigModule, ConfigService } from '@nestjs/config';
import { HealthModule } from '@lib-infrastructure/core';
import { ServiceDiscoveryModule } from '@org/service-discovery-client';
import {
  DatabaseModule,
  UnitOfWork,
  createDatabaseIndicator,
  getDatabaseConnectionToken,
  getUnitOfWorkToken,
  type DatabaseConnection,
} from '@lib-infrastructure/database';
import { EventConsumeModule } from '@lib-infrastructure/events';
import { RabbitMQModule, RabbitMQService } from '@lib-infrastructure/rabbitmq';
import { DashboardService } from './application/dashboard.service';
import { DashboardQueries } from './application/dashboard-queries';
import {
  DASHBOARD_RPC,
  DASHBOARD_SIGNAL,
  DASHBOARD_STORE,
  type DashboardSignal,
  type SnapshotRpc,
} from './application/ports/dashboard.port';
import { DASHBOARD_CONFIG, resolveDashboardConfig } from './bootstrap/config';
import { DashboardStorage } from './infrastructure/persistence/dashboard-persistence.entity';
import { MongoDashboardStore } from './infrastructure/persistence/dashboard.store';
import { DashboardRpcClient } from './infrastructure/rpc/dashboard-rpc.client';
import { CentrifugoDashboardSignal } from './infrastructure/realtime/dashboard-signal';
import { DashboardReconciler } from './infrastructure/reconciliation/dashboard-reconciler';
import { DashboardPresentationModule } from './presentation/tcp/dashboard-presentation.module';

@Global()
@Module({})
export class AppModule {
  static async forRoot(): Promise<DynamicModule> {
    const configModule = await ConfigModule.forRoot({
      isGlobal: true,
      cache: true,
    });
    const cfg = resolveDashboardConfig();
    const database = DatabaseModule.forRoot({
      socketTimeoutMS: cfg.mongoSocketTimeoutMs,
    });
    const rabbit = RabbitMQModule.forRootAsync({
      imports: [ConfigModule],
      inject: [ConfigService],
      useFactory: () => ({
        queue: cfg.rabbitmqQueue,
        exchange: cfg.rabbitmqExchange,
        prefetch: 1,
      }),
    });
    // Named aliases select the service retry policy without opening another connection.
    const consumerConnection = getDatabaseConnectionToken('dashboard-consumer');
    const consumerTransactions = getUnitOfWorkToken('dashboard-consumer');
    const consume = EventConsumeModule.forRoot({
      connectionName: 'dashboard-consumer',
    });
    return {
      module: AppModule,
      imports: [
        configModule,
        database,
        DatabaseModule.forFeature([
          { repository: DashboardStorage, collection: cfg.rowsCollection },
        ]),
        rabbit,
        consume,
        ServiceDiscoveryModule.forRoot(),
        DashboardPresentationModule,
        HealthModule.forRootAsync({
          imports: [database, rabbit],
          inject: [getDatabaseConnectionToken(), RabbitMQService],
          useFactory: (
            connection: DatabaseConnection,
            rmq: RabbitMQService,
          ) => ({
            indicators: [
              createDatabaseIndicator(connection),
              {
                name: 'rabbitmq',
                probes: ['ready'],
                check: async () => ({ status: rmq.isReady ? 'up' : 'down' }),
              },
            ],
          }),
        }),
      ],
      providers: [
        {
          provide: consumerConnection,
          useExisting: getDatabaseConnectionToken(),
        },
        {
          provide: consumerTransactions,
          inject: [getDatabaseConnectionToken()],
          useFactory: (connection: DatabaseConnection) =>
            new UnitOfWork(connection, { maxAttempts: 100, retryDelayMs: 5 }),
        },
        { provide: DASHBOARD_CONFIG, useValue: cfg },
        {
          provide: DASHBOARD_RPC,
          useFactory: () => new DashboardRpcClient(cfg.registryUrl),
        },
        {
          provide: DASHBOARD_SIGNAL,
          inject: [DASHBOARD_RPC],
          useFactory: (rpc: SnapshotRpc) =>
            new CentrifugoDashboardSignal(cfg, rpc),
        },
        {
          provide: DASHBOARD_STORE,
          inject: [
            DashboardStorage,
            getDatabaseConnectionToken(),
            DASHBOARD_SIGNAL,
            DASHBOARD_RPC,
          ],
          useFactory: async (
            storage: DashboardStorage,
            connection: DatabaseConnection,
            signal: DashboardSignal,
            rpc: SnapshotRpc,
          ) => {
            await storage.onModuleInit();
            const store = new MongoDashboardStore(
              connection,
              new UnitOfWork(connection, { maxAttempts: 100, retryDelayMs: 5 }),
              cfg,
              signal,
              rpc,
            );
            await store.initialize();
            return store;
          },
        },
        DashboardService,
        {
          provide: DashboardQueries,
          inject: [DASHBOARD_STORE],
          useFactory: (store: MongoDashboardStore) => store.queries,
        },
        {
          provide: DashboardReconciler,
          inject: [DASHBOARD_STORE, DASHBOARD_RPC],
          useFactory: (store: MongoDashboardStore, rpc: SnapshotRpc) =>
            new DashboardReconciler(store, rpc, cfg),
        },
      ],
      exports: [
        DashboardService,
        DASHBOARD_STORE,
        consumerConnection,
        consumerTransactions,
      ],
    };
  }
}
