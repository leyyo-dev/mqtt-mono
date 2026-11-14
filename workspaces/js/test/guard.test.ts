import { guardSuite } from '@leyyo/test/vitest';

guardSuite(1, '@leyyo/mqtt-js', () => import('@leyyo/mqtt-js'));
