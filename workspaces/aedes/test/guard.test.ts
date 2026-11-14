import { guardSuite } from '@leyyo/test/vitest';

guardSuite(1, '@leyyo/mqtt-aedes', () => import('@leyyo/mqtt-aedes'));
