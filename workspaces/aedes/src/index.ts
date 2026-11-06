import './guard.ts';

export { AedesProvider, AedesSetup, type AedesSetupOptions } from './aedes.ts';
// The library, for its types and for what Leyyo does not offer; applications never install it.
export { Aedes, type AedesOptions, type Client as AedesClient } from 'aedes';
