import { onShutdown, shutdownTelemetry } from '@lib-infrastructure/observability/register';
import { JsonLogger } from '@lib-infrastructure/observability';
import { ConfigService } from '@nestjs/config';
import { NestFactory } from '@nestjs/core';
import { Transport, type MicroserviceOptions } from '@nestjs/microservices';
import { startRabbitMQ } from '@lib-infrastructure/rabbitmq';
import { AppModule } from './app.module';

async function bootstrap() {
  const app = await NestFactory.create(AppModule.forRoot(), {
    abortOnError: false, logger: new JsonLogger(),
  });
  onShutdown(async () => {
    try { await app.close(); }
    finally { await shutdownTelemetry(); }
  });
  try {
    const config = app.get(ConfigService);
    app.connectMicroservice<MicroserviceOptions>({
      transport: Transport.TCP,
      options: {
        host: config.get<string>('DASHBOARD_HOST', '127.0.0.1'),
        port: Number(config.get<string>('PORT', '4010')),
      },
    });
    await app.init();
    await startRabbitMQ(app);
    await app.startAllMicroservices();
  } catch (error) {
    await app.close();
    throw error;
  }
}

void bootstrap().catch(async () => {
  new JsonLogger().error(
    'Dashboard service startup failed; check configuration and dependency availability',
  );
  await shutdownTelemetry();
  process.exitCode = 1;
});
