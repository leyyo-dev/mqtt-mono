// aedes-persistence-redis ships no types; only what `AedesRedis` passes to it is declared.
declare module 'aedes-persistence-redis' {
  import type { Redis } from '@leyyo/cache-ioredis/sdk';

  interface PersistenceRedisOptions {
    /** The connection it runs its commands on; it never opens one of its own then. */
    readonly conn: Redis;
    /** The most queued messages a client gets when it connects; 1000 by default. */
    readonly maxSessionDelivery?: number;
    /** The seconds a queued packet lives; 0 keeps it without an end. */
    readonly packetTTL?: (packet: unknown) => number;
  }

  function persistence(options: PersistenceRedisOptions): object;

  export default persistence;
}
