import './leyyo/guard.ts';

export { AedesProvider, AedesSetup, type AedesSetupOptions } from './aedes.ts';
export type { AedesCluster, AedesClusterParts } from './aedes-cluster.ts';
// The library, for its types and for what Leyyo does not offer; applications never install it.
export { Aedes, type AedesOptions, type Client as AedesClient } from 'aedes';
