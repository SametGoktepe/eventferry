import {
  Relay,
  type EnqueueableStore,
  type OutboxRegistry,
  type OutboxStore,
  type Publisher,
  type RelayOptions,
} from "@eventferry/core";
import {
  ConfigurableModuleBuilder,
  Global,
  Inject,
  Module,
  type BeforeApplicationShutdown,
  type OnApplicationBootstrap,
} from "@nestjs/common";
import { OutboxService } from "./outbox.js";

export interface EventferryModuleOptions {
  /** `PostgresStore`, `MysqlStore` or `MssqlStore`. `OutboxService` and the relay both use it. */
  store: OutboxStore & EnqueueableStore;
  /** Your topics and their payload schemas. `OutboxService.enqueue` validates against it. */
  registry: OutboxRegistry;
  /** Where the relay publishes, e.g. a `KafkaPublisher`. */
  publisher: Publisher;
  /** Relay tuning: batch size, poll interval, retry, DLQ, serializer, logger, hooks, waker. */
  relay?: Omit<RelayOptions, "store" | "publisher">;
}

const { ConfigurableModuleClass, MODULE_OPTIONS_TOKEN } =
  new ConfigurableModuleBuilder<EventferryModuleOptions>().setClassMethodName("forRoot").build();

/**
 * Wires a store, a registry and a relay into a NestJS app. It is global: call
 * `forRoot()` or `forRootAsync()` once, in the root module, and inject
 * `OutboxService` (or `Relay`) anywhere. The relay starts on application
 * bootstrap and drains its in-flight batch on shutdown, before any module's
 * `onApplicationShutdown` runs.
 */
@Global()
@Module({
  providers: [
    {
      provide: OutboxService,
      inject: [MODULE_OPTIONS_TOKEN],
      useFactory: (opts: EventferryModuleOptions) => new OutboxService(opts.registry, opts.store),
    },
    {
      provide: Relay,
      inject: [MODULE_OPTIONS_TOKEN],
      useFactory: (opts: EventferryModuleOptions) =>
        new Relay({ ...opts.relay, store: opts.store, publisher: opts.publisher }),
    },
  ],
  exports: [OutboxService, Relay],
})
export class EventferryModule
  extends ConfigurableModuleClass
  implements OnApplicationBootstrap, BeforeApplicationShutdown
{
  constructor(@Inject(Relay) private readonly relay: Relay) {
    super();
  }

  async onApplicationBootstrap(): Promise<void> {
    await this.relay.start();
  }

  // Not onApplicationShutdown: Nest runs a global module's hooks after every other
  // module's, so a pool ended there would be closed before the in-flight batch is marked.
  async beforeApplicationShutdown(): Promise<void> {
    await this.relay.stop();
  }
}
