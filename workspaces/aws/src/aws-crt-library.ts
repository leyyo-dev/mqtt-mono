import type * as AwsCrtModule from 'aws-crt';

/**
 * aws-crt, loaded on its first use (when a connection opens): an application whose connection
 * never opens never loads it, nor its native part.
 */
interface AwsCrtLibrary {
  /** Loads `aws-crt` once; later calls share the same load. */
  load(): Promise<typeof AwsCrtModule>;
}

class AwsCrtLibraryImpl implements AwsCrtLibrary {
  private _loading: Promise<typeof AwsCrtModule> | undefined;

  load(): Promise<typeof AwsCrtModule> {
    this._loading ??= import('aws-crt');
    return this._loading;
  }
}

/** aws-crt, loaded on its first use. */
export const awsCrtLibrary: AwsCrtLibrary = new AwsCrtLibraryImpl();
