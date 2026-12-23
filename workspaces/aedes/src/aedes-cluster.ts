import type { MqttBrokerHealth } from '@leyyo/mqtt';

/** What a clustered Aedes runs on, opened for one start of the broker. */
export interface AedesClusterParts {
  /**
   * The persistence of Aedes (the contract of `aedes-persistence`): subscriptions, retained
   * messages, sessions and wills. Aedes types its option as `any`, so it is an object here.
   */
  readonly persistence: object;
  /**
   * The message queue of Aedes (the contract of `mqemitter`): what carries a publish to the other
   * pods.
   */
  readonly mq: object;
  /**
   * Asks the store whether it answers, for the health check of the broker: `DOWN` with the state
   * of its connections in the details when one is away. It never throws and never logs. A store
   * without it is not checked.
   */
  check?(): Promise<MqttBrokerHealth>;
  /** Releases what `open` made; called once Aedes closed, or when it does not close in time. */
  close(): Promise<void>;
}

/**
 * The store several pods of an Aedes broker share (`.cluster(...)` of the setup); a package makes
 * it (`AedesRedis` of `@leyyo/mqtt-aedes-redis`).
 */
export interface AedesCluster {
  /**
   * Whether a pod whose broker lost the store takes no traffic: the health check of the broker
   * is critical then, and a `DOWN` of `check` makes the pod not ready instead of `DEGRADED`. For
   * a store without which the broker refuses its clients. Not critical when left out.
   */
  readonly isCritical?: boolean;
  /**
   * Opens the store; called at each start of the broker, after its ports are bound. A failure
   * fails the start.
   */
  open(): Promise<AedesClusterParts>;
}
