import { Module } from '@nestjs/common';
import { GatewayRpcModule } from '@lib-infrastructure/gateway-rpc/worker';
import { DashboardRpcController } from './dashboard-rpc.controller';
import { DashboardEventsController } from '../events/dashboard-events.controller';
@Module({
  imports: [GatewayRpcModule.forRoot()],
  controllers: [DashboardRpcController, DashboardEventsController],
})
export class DashboardPresentationModule {}
