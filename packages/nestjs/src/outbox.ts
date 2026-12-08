import {
  defineOutbox,
  type EnqueueableStore,
  type EnqueueInput,
  type OutboxProducer,
  type OutboxRegistry,
  type StandardSchemaV1,
} from "@eventferry/core";

type Output<R extends OutboxRegistry, K extends keyof R> = StandardSchemaV1.InferOutput<
  R[K]["schema"]
>;

/**
 * Typed, validated enqueue for NestJS. Inject it and call `enqueue` with the
 * transaction your own write runs in, so the event commits with your data.
 *
 * Type it at the injection site with your registry and your driver's
 * transaction type, e.g. `OutboxService<typeof registry, PoolClient>`.
 */
export class OutboxService<R extends OutboxRegistry = OutboxRegistry, Tx = unknown>
  implements OutboxProducer<R, Tx>
{
  private readonly producer: OutboxProducer<R, Tx>;

  constructor(registry: R, store: EnqueueableStore) {
    // defineOutbox infers Tx from the store; under DI it comes from the injection site instead.
    this.producer = defineOutbox(registry, { store }) as unknown as OutboxProducer<R, Tx>;
  }

  /** Validate `msg.payload` against the topic's schema, then insert it inside `tx`. */
  enqueue<K extends keyof R & string>(tx: Tx, topic: K, msg: EnqueueInput<R, K>): Promise<string> {
    return this.producer.enqueue(tx, topic, msg);
  }

  /** Validate an already-parsed value against the topic's schema. */
  validate<K extends keyof R & string>(topic: K, value: unknown): Promise<Output<R, K>> {
    return this.producer.validate(topic, value);
  }

  /** JSON-parse `bytes`, validate against the topic's schema, return the payload. */
  decode<K extends keyof R & string>(
    topic: K,
    bytes: Buffer | Uint8Array | string,
  ): Promise<Output<R, K>> {
    return this.producer.decode(topic, bytes);
  }
}
