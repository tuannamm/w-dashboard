import { Controller, UseFilters } from '@nestjs/common';
import { MessagePattern, Payload } from '@nestjs/microservices';
import {
  CurrentActor,
  createGatewayErrorFilter,
} from '@lib-infrastructure/gateway-rpc/worker';
import type { GatewayActor } from '@lib-infrastructure/gateway-rpc';
import { DashboardService } from '../../application/dashboard.service';
import { DashboardError } from '../../application/dashboard-error';
import {
  DashboardProjectInput,
  DashboardProjectsInput,
  DashboardWidgetsInput,
} from './dashboard.inputs';

export const DashboardErrorFilter = createGatewayErrorFilter({
  service: 'dashboard service',
  map: (error) =>
    error instanceof DashboardError
      ? {
          code: error.code,
          statusCode: error.statusCode,
          message: error.message,
        }
      : undefined,
});
@Controller()
@UseFilters(DashboardErrorFilter)
export class DashboardRpcController {
  constructor(private readonly dashboard: DashboardService) {}
  @MessagePattern('dashboard.me')
  me(
    @Payload() input: DashboardWidgetsInput,
    @CurrentActor() actor: GatewayActor,
  ) {
    return this.dashboard.query('me', actor, input);
  }
  @MessagePattern('dashboard.projects.list')
  projects(
    @Payload() input: DashboardProjectsInput,
    @CurrentActor() actor: GatewayActor,
  ) {
    return this.dashboard.query('projects.list', actor, input);
  }
  @MessagePattern('dashboard.projects.get')
  project(
    @Payload() input: DashboardProjectInput,
    @CurrentActor() actor: GatewayActor,
  ) {
    return this.dashboard.query('projects.get', actor, input);
  }
  @MessagePattern('dashboard.company')
  company(
    @Payload() input: DashboardWidgetsInput,
    @CurrentActor() actor: GatewayActor,
  ) {
    return this.dashboard.query('company', actor, input);
  }
  @MessagePattern('dashboard.admin')
  admin(
    @Payload() input: DashboardWidgetsInput,
    @CurrentActor() actor: GatewayActor,
  ) {
    return this.dashboard.query('admin', actor, input);
  }
}
