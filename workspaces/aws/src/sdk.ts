/**
 * aws-crt, the SDK the driver uses, for its config builders and types:
 * `import { awsCrt } from '@leyyo/mqtt-aws/sdk'`; applications never install it. Kept out of the
 * main entry, so importing the driver loads no SDK; the driver loads it when a connection opens.
 */
export * as awsCrt from 'aws-crt';
