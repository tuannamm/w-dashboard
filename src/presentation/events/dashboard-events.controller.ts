import { Controller } from '@nestjs/common';
import { Payload } from '@nestjs/microservices';
import {
  ConsumedEvent,
  type ConsumedEnvelope,
} from '@lib-infrastructure/events';
import { DashboardService } from '../../application/dashboard.service';
import type { Row } from '../../domain/dashboard';

class DashboardEventData {
  [key: string]: any;
}

@Controller()
export class DashboardEventsController {
  constructor(private readonly dashboard: DashboardService) {}
  @ConsumedEvent({
    type: 'project',
    action: 'created',
    version: 1,
    data: DashboardEventData,
  })
  project_created(@Payload() event: ConsumedEnvelope<Row>): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'project',
    action: 'updated',
    version: 1,
    data: DashboardEventData,
  })
  project_updated(@Payload() event: ConsumedEnvelope<Row>): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'project',
    action: 'archived',
    version: 1,
    data: DashboardEventData,
  })
  project_archived(@Payload() event: ConsumedEnvelope<Row>): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'project',
    action: 'restored',
    version: 1,
    data: DashboardEventData,
  })
  project_restored(@Payload() event: ConsumedEnvelope<Row>): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'project',
    action: 'deleted',
    version: 1,
    data: DashboardEventData,
  })
  project_deleted(@Payload() event: ConsumedEnvelope<Row>): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'project',
    action: 'member_added',
    version: 1,
    data: DashboardEventData,
  })
  project_member_added(@Payload() event: ConsumedEnvelope<Row>): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'project',
    action: 'member_removed',
    version: 1,
    data: DashboardEventData,
  })
  project_member_removed(
    @Payload() event: ConsumedEnvelope<Row>,
  ): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'project',
    action: 'manager_changed',
    version: 1,
    data: DashboardEventData,
  })
  project_manager_changed(
    @Payload() event: ConsumedEnvelope<Row>,
  ): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'project',
    action: 'budget_changed',
    version: 1,
    data: DashboardEventData,
  })
  project_budget_changed(
    @Payload() event: ConsumedEnvelope<Row>,
  ): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'project',
    action: 'submitted',
    version: 1,
    data: DashboardEventData,
  })
  project_submitted(@Payload() event: ConsumedEnvelope<Row>): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'project',
    action: 'review_approved',
    version: 1,
    data: DashboardEventData,
  })
  project_review_approved(
    @Payload() event: ConsumedEnvelope<Row>,
  ): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'project',
    action: 'review_rejected',
    version: 1,
    data: DashboardEventData,
  })
  project_review_rejected(
    @Payload() event: ConsumedEnvelope<Row>,
  ): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'task',
    action: 'created',
    version: 1,
    data: DashboardEventData,
  })
  task_created(@Payload() event: ConsumedEnvelope<Row>): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'task',
    action: 'status_changed',
    version: 1,
    data: DashboardEventData,
  })
  task_status_changed(@Payload() event: ConsumedEnvelope<Row>): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'task',
    action: 'assigned',
    version: 1,
    data: DashboardEventData,
  })
  task_assigned(@Payload() event: ConsumedEnvelope<Row>): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'task',
    action: 'assignee_changed',
    version: 1,
    data: DashboardEventData,
  })
  task_assignee_changed(
    @Payload() event: ConsumedEnvelope<Row>,
  ): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'task',
    action: 'review_requested',
    version: 1,
    data: DashboardEventData,
  })
  task_review_requested(
    @Payload() event: ConsumedEnvelope<Row>,
  ): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'task',
    action: 'completed',
    version: 1,
    data: DashboardEventData,
  })
  task_completed(@Payload() event: ConsumedEnvelope<Row>): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'task',
    action: 'type_changed',
    version: 1,
    data: DashboardEventData,
  })
  task_type_changed(@Payload() event: ConsumedEnvelope<Row>): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'task',
    action: 'deleted',
    version: 1,
    data: DashboardEventData,
  })
  task_deleted(@Payload() event: ConsumedEnvelope<Row>): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'time_entry',
    action: 'created',
    version: 1,
    data: DashboardEventData,
  })
  time_entry_created(@Payload() event: ConsumedEnvelope<Row>): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'time_entry',
    action: 'updated',
    version: 1,
    data: DashboardEventData,
  })
  time_entry_updated(@Payload() event: ConsumedEnvelope<Row>): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'time_entry',
    action: 'deleted',
    version: 1,
    data: DashboardEventData,
  })
  time_entry_deleted(@Payload() event: ConsumedEnvelope<Row>): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'timesheet',
    action: 'submitted',
    version: 1,
    data: DashboardEventData,
  })
  timesheet_submitted(@Payload() event: ConsumedEnvelope<Row>): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'timesheet',
    action: 'approved',
    version: 1,
    data: DashboardEventData,
  })
  timesheet_approved(@Payload() event: ConsumedEnvelope<Row>): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'timesheet',
    action: 'rejected',
    version: 1,
    data: DashboardEventData,
  })
  timesheet_rejected(@Payload() event: ConsumedEnvelope<Row>): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'approval_request',
    action: 'created',
    version: 2,
    data: DashboardEventData,
  })
  approval_request_created(
    @Payload() event: ConsumedEnvelope<Row>,
  ): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'approval_request',
    action: 'approved',
    version: 2,
    data: DashboardEventData,
  })
  approval_request_approved(
    @Payload() event: ConsumedEnvelope<Row>,
  ): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'approval_request',
    action: 'rejected',
    version: 2,
    data: DashboardEventData,
  })
  approval_request_rejected(
    @Payload() event: ConsumedEnvelope<Row>,
  ): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'approval_request',
    action: 'changes_requested',
    version: 1,
    data: DashboardEventData,
  })
  approval_request_changes_requested(
    @Payload() event: ConsumedEnvelope<Row>,
  ): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'approval_request',
    action: 'withdrawn',
    version: 1,
    data: DashboardEventData,
  })
  approval_request_withdrawn(
    @Payload() event: ConsumedEnvelope<Row>,
  ): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'user',
    action: 'created',
    version: 1,
    data: DashboardEventData,
  })
  user_created(@Payload() event: ConsumedEnvelope<Row>): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'user',
    action: 'status_changed',
    version: 1,
    data: DashboardEventData,
  })
  user_status_changed(@Payload() event: ConsumedEnvelope<Row>): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'user',
    action: 'profile_updated',
    version: 1,
    data: DashboardEventData,
  })
  user_profile_updated(@Payload() event: ConsumedEnvelope<Row>): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'project_type',
    action: 'created',
    version: 1,
    data: DashboardEventData,
  })
  project_type_created(@Payload() event: ConsumedEnvelope<Row>): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'project_type',
    action: 'updated',
    version: 1,
    data: DashboardEventData,
  })
  project_type_updated(@Payload() event: ConsumedEnvelope<Row>): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'project_type',
    action: 'activated',
    version: 1,
    data: DashboardEventData,
  })
  project_type_activated(
    @Payload() event: ConsumedEnvelope<Row>,
  ): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'project_type',
    action: 'deactivated',
    version: 1,
    data: DashboardEventData,
  })
  project_type_deactivated(
    @Payload() event: ConsumedEnvelope<Row>,
  ): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'task_type',
    action: 'created',
    version: 1,
    data: DashboardEventData,
  })
  task_type_created(@Payload() event: ConsumedEnvelope<Row>): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'task_type',
    action: 'updated',
    version: 1,
    data: DashboardEventData,
  })
  task_type_updated(@Payload() event: ConsumedEnvelope<Row>): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'task_type',
    action: 'activated',
    version: 1,
    data: DashboardEventData,
  })
  task_type_activated(@Payload() event: ConsumedEnvelope<Row>): Promise<void> {
    return this.dashboard.consume(event);
  }
  @ConsumedEvent({
    type: 'task_type',
    action: 'deactivated',
    version: 1,
    data: DashboardEventData,
  })
  task_type_deactivated(
    @Payload() event: ConsumedEnvelope<Row>,
  ): Promise<void> {
    return this.dashboard.consume(event);
  }
}
