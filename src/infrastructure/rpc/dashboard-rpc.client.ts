import { ServiceRpcClient } from '@org/service-discovery-client';
import type { SnapshotRpc } from '../../application/ports/dashboard.port';
import type { Row } from '../../domain/dashboard';

export class DashboardRpcClient implements SnapshotRpc {
  private readonly client: ServiceRpcClient;
  constructor(registryUrl: string) {
    this.client = new ServiceRpcClient({ registryUrl, rpcTimeoutMs: 10000 });
  }
  send(service: string, pattern: string, payload: Row): Promise<any> {
    return this.client.send(service, pattern, payload);
  }
  onModuleDestroy(): void {
    this.client.close();
  }
}
