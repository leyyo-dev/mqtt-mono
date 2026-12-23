import { guardSuite } from '@leyyo/test/vitest';

guardSuite(1, '@leyyo/mqtt-aedes-redis', () => import('@leyyo/mqtt-aedes-redis'));
