import { AsyncLocalStorage } from 'node:async_hooks';
import {
  callSignal,
  asl,
  callDeadline,
  callHandler,
  BaseError,
  config,
  type ConnectionDirection,
  connections,
  correlation,
  DeveloperError,
  HandlerTimeoutError,
  headerAliases,
  type HookSet,
  logger,
  messaging,
  messagingCommandTool,
  type MessagingEndpointInput,
  messagingHookTool,
  type MessagingPolicy,
  messagingPolicyTool,
  type MessagingReaderCommand,
  type MessagingTarget,
  propagation,
  sourceHookTool,
  systemInfo,
  sourceSettings,
  type SourceSettings,
  timeLimits,
  tracing,
} from '@leyyo/core';
import { randomUUID } from 'node:crypto';
import { retryTool, type RetryOptions } from '@leyyo/util-retry';
import type { MqttAuthenticationError } from './errors/mqtt-authentication.error.ts';
import type { MqttQuotaError } from './errors/mqtt-quota.error.ts';
import { MqttTimeoutError } from './errors/mqtt-timeout.error.ts';
import { MqttUnavailableError } from './errors/mqtt-unavailable.error.ts';
import { MqttConfig } from './config/mqtt.config.ts';
import type { MqttConnectionScope } from './mqtt-connection-scope.ts';
import { mqttHooks, type MqttHook } from './hooks.ts';
import { DIRECT_TOPIC, mqttMetrics, UNMATCHED_FILTER, type MqttReceiveResult } from './metrics.ts';
import { mqttCall } from './mqtt-call.ctx.ts';
import type { MqttFormat } from './mqtt-format.ts';
import type { CloudEventsMode } from './cloud-events-mode.ts';
import { mqttRelay } from './relay.ts';
import type { SubscriberStatus } from './subscriber-status.ts';
import { mqttTopic } from './topic.ts';
import { FQN } from './leyyo/namespace.ts';

/** A `data-version` header: a positive integer without leading zeros. */
const DATA_VERSION = /^[1-9][0-9]*$/;

/** The error classes a driver maps an error of its library to (`MqttBase.errorClassOf`). */
export type MqttErrorClass =
  | typeof MqttUnavailableError
  | typeof MqttQuotaError
  | typeof MqttTimeoutError
  | typeof MqttAuthenticationError;

/** The name of an MQTT connection created without one. */
export const MQTT_DEFAULT_NAME = 'main';

/** The options every driver shares; a driver's options and config extend them. */
export interface MqttOptions {
  /**
   * A first segment written before every topic on the wire (`prod` → `prod/devices/42/telemetry`),
   * so several environments or applications can share one server. Kebab-case; none by default.
   */
  readonly prefix?: string | undefined;
  /**
   * Whether the context fields of a received message's W3C `baggage` (tenant, user, ...) are taken
   * into the handler's context. MQTT messages often come from devices, which could set any field,
   * so turn it on only when every publisher on the server is trusted. The transport's own setting
   * wins; without one `PROPAGATION_TRUSTED_KINDS` of `@leyyo/core` decides for the `mqtt` kind
   * (none by default). The trace context is read either way.
   */
  readonly isBaggageTrusted?: boolean | undefined;
  /**
   * How the connection writes its messages as CloudEvents 1.0 (MQTT binding): `off` (the default),
   * `binary` (the attributes as MQTT 5 user properties, without a prefix) or `structured` (the
   * event as the payload, `application/cloudevents+json`). `MQTT_CLOUD_EVENTS` wins over it. A
   * subscriber reads every mode; on MQTT 3.1.1, which carries no content type, it takes a payload
   * as a structured event only while the connection writes `structured`.
   */
  readonly cloudEvents?: CloudEventsMode | undefined;
  /**
   * How long a handler may take with one message, in milliseconds: 1 to 3 600 000, 60 000 by
   * default; a subscriber may give its own. A handler that takes longer is logged as failed with
   * `HandlerTimeoutError` of `@leyyo/core`, its signal is aborted and the message is acknowledged,
   * so a hung handler never holds the connection (MQTT.js reads the next packet, a keepalive
   * answer too, only once a message is acknowledged). The handler itself is not stopped
   * (JavaScript cannot cancel a promise); it should stop when its signal aborts.
   */
  readonly handlerTimeoutMs?: number | undefined;
  /**
   * How long the subscriber waits, after a handler timed out and its signal was aborted, for the
   * handler to end before it takes the next message, in milliseconds (0 to 600 000); 5 % of the
   * handler's timeout by default, at least 1000 (the same rule in every messaging area of Leyyo).
   * A handler still running then is logged and left behind.
   */
  readonly handlerGraceMs?: number | undefined;
  /**
   * The longest one call of the connection may take, in milliseconds (0 to 3 600 000): connecting,
   * a publish, a subscribe or unsubscribe, the health check (`dsr.10.3`). 120 000 by default: a
   * ceiling that only ends a call that would wait forever, never a slow one; `0` turns it off. A
   * call past it fails with `MqttTimeoutError` (504), which never marks the connection down (a
   * health check past it is `MqttUnavailableError`); a subscription the server takes later is
   * unsubscribed. The library's own timeouts (`connectTimeoutMs`) still apply within it.
   */
  readonly callTimeoutMs?: number | undefined;
  /**
   * The most messages one subscriber holds, waiting for its handler or being handled (1 to
   * 1 000 000); 1000 by default (`prd.6.1`). A message past it is dropped and acknowledged, with a
   * warning the first time and the result `dropped` in the metrics: a flood of devices never grows
   * the memory without end. MQTT.js reads one message at a time, so it matters mostly for aws-crt,
   * which delivers every message at once.
   */
  readonly maxPending?: number | undefined;
  /**
   * The filters an earlier deploy subscribed that this one no longer has, exactly as they went to
   * the server (the prefix and the shared group included: `$share/workers/prod/jobs/#`). A
   * persistent session keeps them on the server, which goes on sending their messages, for a
   * shared group instead of to its other members. The connection unsubscribes them each time it
   * opens a persistent session; remove them once every pod ran with it.
   */
  readonly retiredFilters?: readonly string[] | undefined;
  /**
   * Whether the connection opens at start also without subscribers. Off by default (on for the
   * memory driver): a connection with a subscriber opens at start, one without opens on its first
   * publish (or other call), so its library is loaded and its connection made only then, and a
   * wrong secret shows there. Its config is still read and checked at start. `MQTT_EAGER` wins over
   * it.
   */
  readonly eager?: boolean | undefined;
  /**
   * Whether its subscribers subscribe at start; on by default. Off, they are held back (logged
   * once, waiting in the health check) until `mqttSubscribers.start(...)`: one image runs web pods
   * without subscribers and worker pods with them. `MQTT_LISTENERS` wins over it.
   */
  readonly listeners?: boolean | undefined;
  /**
   * How long the client of the connection lives: `process` (default), one client for the process;
   * `request`, one client per request, only on a driver that runs per request
   * (`connectionScopes`), else a developer error (`leyyo.mqtt.unsupported-scope`). Given in code
   * only: no driver config reads it, as it follows the runtime, not the deployment.
   */
  readonly connectionScope?: MqttConnectionScope | undefined;
}

/**
 * Where a connection takes its settings from, given by its setup: the options themselves, or the
 * config section to read them from at bootstrap (`SourceSettings` of `@leyyo/core`).
 */
export type MqttSettings<O extends object, C extends object> = SourceSettings<O, C>;

/** The publisher side of a target: the marker of its messages, and whether `declare` named it. */
interface MqttWriter {
  readonly marker: () => void;
  /** What the endpoint is built from: the template or the policy; none for `DIRECT_TOPIC`. */
  reported: MessagingTarget | undefined;
  isDeclared: boolean;
}

/**
 * What only the packages of leyyo use of a connection (`nam.1.6`).
 * @internal
 */
export interface MqttBaseLeyyo<O> {
  /** The options of the connection, read from its config on the first call (after the load). */
  options(): O;
  /** What `.native(...)` gave the driver; `undefined` without it. */
  readonly library: unknown;
  /**
   * Whether the connection opens at start also without subscribers: `MQTT_EAGER`, else its own
   * `eager`. Reads its options (after the config load).
   * @throws {DeveloperError} `leyyo.mqtt.eager-request` for `MQTT_EAGER=true` on a connection
   * of the request scope.
   */
  isEager(): boolean;
  /**
   * Whether its subscribers subscribe at start: `MQTT_LISTENERS`, else its own `listeners`. Reads
   * its options (after the config load).
   */
  isListening(): boolean;
  /**
   * Whether the connection keeps a persistent session on the server (MQTT.js `clean: false`, a
   * rejoining `sessionBehavior` of aws-crt): the server queues the messages of its subscriptions
   * while it is away and sends them as soon as it opens. Reads its options (after the config load).
   */
  isPersistent(): boolean;
  /**
   * The endpoints the connection has now, as they were given to the hooks: those of its living
   * subscribers (paused ones too) and the writers it declared (`declare`); none while it is closed.
   * The pool gives them to `messagingHookTool.registerSource`, for a hook attached after they
   * were declared.
   */
  endpoints(): MessagingEndpointInput[];
  /** Pauses the subscribers the command of the hub names (`docs/hooks.md` 7.4 of leyyo/common-mono). */
  pauseReaders(command: MessagingReaderCommand): Promise<void>;
  /** Resumes the subscribers the command names that no other pause holds. */
  resumeReaders(command: MessagingReaderCommand): Promise<void>;
  /**
   * Registers a subscriber on this side only, before its connection opens: a message the server
   * sends as soon as it opens (a persistent session's queue) finds its handler, so it is never
   * acknowledged without one. `subscribe()` of the result tells the server. With the checks of
   * `subscribe`.
   */
  register(options: MqttSubscribeOptions): MqttRegistration;
}

/**
 * A subscriber registered on this side only (`$leyyo.register`): it takes the messages that
 * match it from the start, and the server learns of it with `subscribe()`.
 * @internal
 */
export interface MqttRegistration {
  /** The subscription; `stop()` ends it, subscribed or not. */
  readonly subscription: MqttSubscription;
  /**
   * Subscribes it on the server (opening a connection left for its first use); nothing for one a
   * pause holds. A failure keeps the registration: `cancel()` or `subscription.stop()` ends it.
   * @throws {MqttUnavailableError} and the other errors of `subscribe`.
   */
  subscribe(): Promise<void>;
  /** Forgets it on this side, without telling the server: after a subscribe that failed. */
  cancel(): void;
}

/** The quality of service: 0 at most once, 1 at least once, 2 exactly once. */
export type MqttQos = 0 | 1 | 2;

/** A message to publish. */
export interface MqttPublishInput<D = unknown> {
  /** The payload: any value for `json`, a string for `text`, bytes for `binary`. */
  readonly data: D;
  /** How the payload is written; `json` by default. */
  readonly format?: MqttFormat;
  /** 1 by default. */
  readonly qos?: MqttQos;
  /** Whether the broker keeps the message and sends it to every new subscriber; false by default. */
  readonly retain?: boolean;
  /** The version of the payload's shape; 1 by default. Topics never carry a version. */
  readonly dataVersion?: number;
  /**
   * Own headers, sent as MQTT 5 user properties; refused on a connection without them. The names
   * of `RESERVED_HEADERS` are written by the connection.
   */
  readonly headers?: Readonly<Record<string, string>>;
  /**
   * The time after which the message is not handled anymore: a `Date` or epoch milliseconds; none
   * by default. It travels as the `deadline` user property (`callDeadline.toMessage` of
   * `@leyyo/core`, ISO 8601 in UTC), so it needs MQTT 5. A subscriber that gets the message after
   * it does not run its handler: the message is acknowledged, logged as a warning and counted as
   * `expired`; one in time gives its handler the time left as the deadline of its call
   * (`callDeadline.remainingMs`, `callDeadline.signal`), so the calls it makes send it on. Given
   * per message, never taken from the deadline of the call that publishes: a message published by
   * a request is meant to outlive it. The Message Expiry Interval of the PUBLISH is set from it
   * too (the time left in whole seconds, rounded up, at least 1), so the server drops a message
   * it still holds past the deadline: one queued for a session that is away, a retained one.
   */
  readonly deadline?: Date | number;
  /**
   * The template the topic was filled from (`devices/{deviceId}/commands`), by itself or by its
   * policy (`MessagingPolicy` of `@leyyo/core`); the metrics and the endpoints label the message
   * with it, never with the filled topic. `@PublishTopic` gives it; `(direct)` when left out (or
   * the policy's target when the topic was given by its policy).
   */
  readonly template?: MessagingTarget;
  /**
   * The `type` of the message as a CloudEvent, when the connection writes CloudEvents
   * (`cloudEvents`): the FQN of the event; the template (else the topic) when missing.
   */
  readonly type?: string;
}

/** A received message. */
export interface MqttMessage<D = unknown> {
  /** The topic it was published to, without the prefix of the connection. */
  readonly topic: string;
  /** The filter of the subscription that matched it, as given (`devices/+/telemetry`). */
  readonly filter: string;
  readonly data: D;
  /** The version of the payload's shape; 1 when the message does not say. */
  readonly dataVersion: number;
  /** The user properties, names in lower case; empty without MQTT 5. */
  readonly headers: Readonly<Record<string, string>>;
  readonly qos: MqttQos;
  /** Whether the broker kept it and sends it to every new subscriber. */
  readonly isRetained: boolean;
  /** Whether the broker sends it again, after a lost acknowledgement. */
  readonly isDuplicate: boolean;
}

/** A subscriber: the filters and what it does with each message. */
export interface MqttSubscribeOptions<D = unknown> {
  /**
   * Filters, where `+` stands for one segment and `#` for the last ones, by themselves or by their
   * policy (`MessagingPolicy` of `@leyyo/core`, its `target` the filter); a service outside a
   * policy's readers is refused.
   */
  readonly filters: MessagingTarget | readonly MessagingTarget[];
  /** The highest QoS to receive with; 1 by default. */
  readonly qos?: MqttQos;
  /**
   * A shared subscription: of the subscribers of the group, on any connection of the server, one
   * gets each message (`$share/<group>/<filter>` on the wire). Kebab-case; none by default.
   */
  readonly group?: string;
  /** Why the subscriber is there, in a few words; it goes to the central application with it. */
  readonly reason?: string;
  /** How the payload is read; `json` by default. A payload it cannot read is logged and dropped. */
  readonly format?: MqttFormat;
  /**
   * How long the handler may take with one message, in milliseconds (1 to 3 600 000); the
   * connection's `handlerTimeoutMs` by default.
   */
  readonly handlerTimeoutMs?: number;
  /**
   * Runs for each message in a context of its own (kind `mqtt`: a call from outside the service,
   * whose writes follow the field rules), with the message's correlation id. Messages of one
   * subscription are handled one after the other, in the order they came; a failure is logged
   * and the message is dropped. A message with an empty payload clears a retained message (the
   * broker forwards it to the subscribers) and never reaches the handler, nor does one whose
   * `data-version` is not a positive integer. `signal` aborts with `HandlerTimeoutError` when the
   * handler took longer than its `handlerTimeoutMs`, and with `MqttUnavailableError`
   * (`op: 'stop'`) when the subscription stops or the connection closes (not when this handler
   * stops it or closes it itself). The calls the handler makes without a signal follow another one
   * (`callSignal`, `ctx.signal` of a subscriber): aborted at the timeout, never by a stop.
   */
  readonly handler: (message: MqttMessage<D>, signal: AbortSignal) => Promise<void>;
}

/** A running subscriber. */
export interface MqttSubscription {
  /** The filters, as given. */
  readonly filters: readonly string[];
  /** The group of a shared subscription. */
  readonly group: string | undefined;
  /**
   * Stops receiving, aborts the signals of its handlers (`MqttUnavailableError`, `op: 'stop'`),
   * then waits for the messages already received; a handler that ignores its signal is waited for
   * up to its time limit. Called from its own handler it aborts nothing and does not wait for them (they wait for that handler): it ends once the server is told, and the
   * messages already received are still handled after the handler.
   */
  stop(): Promise<void>;
}

/** A message as the driver sends it. */
export interface MqttWireOutgoing {
  readonly payload: Uint8Array;
  readonly qos: MqttQos;
  readonly retain: boolean;
  /** The MIME type of the payload; sent as a property on MQTT 5. */
  readonly contentType: string;
  /** User properties; empty without MQTT 5. */
  readonly headers: Readonly<Record<string, string>>;
  /**
   * The Message Expiry Interval of the PUBLISH (MQTT 5), in whole seconds from 1: the time left
   * to the `deadline` of the publish, rounded up, so the server drops a message it still holds
   * past it. Missing without a deadline and without MQTT 5; a driver sends it as it is.
   */
  readonly expirySeconds?: number;
}

/** A message as the driver receives it. */
export interface MqttWireIncoming {
  /** The topic, with the prefix. */
  readonly topic: string;
  readonly payload: Uint8Array;
  readonly qos: MqttQos;
  readonly isRetained: boolean;
  readonly isDuplicate: boolean;
  /** User properties, names in lower case; empty without MQTT 5. */
  readonly headers: Readonly<Record<string, string>>;
  /** The content type of the payload (MQTT 5), when the sender gave one. */
  readonly contentType?: string;
  /**
   * The subscription identifiers the server gave the message (MQTT 5); it goes to those
   * subscriptions only. Without them, or when one names no subscription whose filter matches (an
   * id of an earlier deploy, queued by a persistent session), it goes to every subscription whose
   * filter matches.
   */
  readonly subscriptionIds?: readonly number[];
}

/** A filter as the driver subscribes to it, with the prefix and the `$share` part. */
export interface MqttWireFilter {
  readonly filter: string;
  readonly qos: MqttQos;
}

/** The longest Message Expiry Interval of MQTT 5: a four-byte integer of seconds. */
const MAX_EXPIRY_SECONDS = 0xffff_ffff;

/** User properties the connection writes itself. */
export const RESERVED_HEADERS: readonly string[] = Object.freeze([
  'correlation-id',
  'data-version',
  'content-type',
  callDeadline.messageHeader.toLowerCase(),
]);

const NAME = /^[a-z][a-z0-9]*(-[a-z0-9]+)*$/;

/** The content type of a CloudEvent in structured mode. */
const STRUCTURED_TYPE = 'application/cloudevents+json';

/** The attributes of a CloudEvent a connection writes, as user properties in binary mode. */
const CE_ATTRIBUTES: readonly string[] = Object.freeze([
  'specversion',
  'id',
  'source',
  'type',
  'time',
  'datacontenttype',
  'dataversion',
]);

const CONTENT_TYPES: Readonly<Record<MqttFormat, string>> = {
  json: 'application/json',
  text: 'text/plain',
  binary: 'application/octet-stream',
};

const log = logger.named(FQN.of('MqttBase'));

/** How a subscriber of the pod is doing: an entry of `MqttBase.subscribers()`. */
export interface MqttSubscriberState {
  /** Its filters, as given (without the shared group and the prefix). */
  readonly filters: readonly string[];
  /** Its shared group, when it has one. */
  readonly group?: string;
  readonly status: SubscriberStatus;
  /** The messages its handler runs now: 0 or 1, as it handles them one after the other. */
  readonly handling: number;
}

interface Running {
  /**
   * The subscription identifier of MQTT 5, unique on the connection: derived from its wire filters
   * (`_subscriptionIdOf`), so it stays the same across a deploy that adds, removes or reorders subscribers.
   */
  readonly id: number;
  readonly filters: readonly string[];
  readonly wire: readonly MqttWireFilter[];
  readonly group: string | undefined;
  readonly format: MqttFormat;
  /** How long the handler may take with one message; the connection's when the subscriber gives none. */
  readonly handlerTimeoutMs: number | undefined;
  readonly handler: (message: MqttMessage, signal: AbortSignal) => Promise<void>;
  /** The marker of each filter's endpoint, called with every message it matched. */
  readonly readers: ReadonlyMap<string, () => void>;
  /** The endpoint of each filter, as reported; the hub pauses a subscriber by them. */
  readonly endpoints: readonly MessagingEndpointInput[];
  chain: Promise<void>;
  /** Whether shutdown stopped waiting for this subscription to drain. */
  abandoned: boolean;
  /** The messages in `chain`, waiting or being handled (`maxPending` at most). */
  pending: number;
  /** Whether a message was dropped for a full chain: the first drop is a warning, the next debug lines. */
  isFullTold: boolean;
  /** The messages that came for it while paused, handled when it resumes (`MAX_HELD` at most). */
  held: { readonly topic: string; readonly filter: string; readonly wire: MqttWireIncoming }[];
  /** The message its chain waits for now, while its handler runs within the time limit. */
  turn: Turn | undefined;
  /** Ends the tries in the background after a resume that failed (`_retryResume`). */
  resuming?: AbortController | undefined;
  /** Whether its subscribe is under way (at subscribe or on a resume). */
  isStarting: boolean;
  /**
   * Whether the server refused it when a new session subscribed every subscriber again
   * (`resubscribe`): it takes nothing until a try in the background gets it subscribed.
   */
  isLost: boolean;
  /**
   * Aborted when it stops or its connection closes (not from its own handler): the signals of its
   * handlers abort with `MqttUnavailableError` (`op: 'stop'`), the one running and those after.
   */
  readonly stopping: AbortController;
}

/** One message of a subscriber being handled: what its handler's calls run inside. */
interface Turn {
  readonly running: Running;
}

/** How long the last messages of a stopped filter may still come without a warning. */
const STOPPED_GRACE_MS = 10_000;
/** The time between two warnings about messages no subscriber has a filter for. */
const UNMATCHED_EVERY_MS = 60_000;

/** The most messages a paused subscriber keeps for its resume; more are dropped, with a warning. */
const MAX_HELD = 1000;
/** The largest subscription identifier of MQTT 5 (§3.8.2.1.2); the smallest is 1. */
const MAX_SUBSCRIPTION_ID = 268_435_455;
/** The offset basis and the prime of the 32-bit FNV-1a hash that derives subscription ids. */
const FNV_OFFSET = 0x811c9dc5;
const FNV_PRIME = 0x01000193;

/** How long a handler may take with one message when neither the subscriber nor the connection says. */
const DEFAULT_HANDLER_TIMEOUT_MS = 60_000;
/** The longest `handlerTimeoutMs` taken: an hour. */
const MAX_HANDLER_TIMEOUT_MS = 3_600_000;
/** The longest a call of the connection takes when `callTimeoutMs` says nothing. */
const DEFAULT_CALL_TIMEOUT_MS = 120_000;
/** The most messages a subscriber holds when `maxPending` says nothing. */
const DEFAULT_MAX_PENDING = 1000;

/** The scopes of a driver that opens one client for the process. */
const PROCESS_SCOPE: readonly MqttConnectionScope[] = Object.freeze(['process']);

/**
 * The tries of a subscription the server refused after a new session: 1 s, doubling up to 30 s,
 * until it is taken or the connection closes.
 */
const RESUBSCRIBE_RETRY: RetryOptions = {
  times: Number.MAX_SAFE_INTEGER,
  delayMs: 1000,
  maxDelayMs: 30_000,
};
/** The waits between the tries of a resume that failed: 1 s doubled up to 30 s, spread by ±20 %. */
const RESUME_RETRY: RetryOptions = { times: 0, delayMs: 1000, maxDelayMs: 30_000, jitter: 0.2 };
/** The numeric options with the smallest and the largest value each takes. */
const LIMITED_OPTIONS = {
  handlerGraceMs: [0, 600_000],
  callTimeoutMs: [0, 3_600_000],
  maxPending: [1, 1_000_000],
} as const;
/** What `bounded` races a call with. */
const LATE = Symbol('late');

/**
 * A named connection to an MQTT server. Drivers extend it and implement the protected methods;
 * the base checks topics and filters, writes the headers, hands every received message to the
 * subscribers whose filters match it, each in a context of its own, and tells the driver when to
 * acknowledge it. `N` is the type of `native`, `O` the options, `C` the config (`O` unless the
 * driver says otherwise).
 * @see MQTT 3.1.1 / 5.0
 */
export abstract class MqttBase<
  N = unknown,
  O extends MqttOptions = MqttOptions,
  C extends object = O,
> {
  /**
   * The setup of the connection `main`, configured: `{Driver}.configure({ ... })`. The steps after
   * it (`.native(...)`, `.hook(...)`) chain; `.attach()` is optional: it builds the connection there
   * and returns it, else the connection is built when the application starts.
   */
  static configure<S extends { configure(value: never): S }>(
    this: { create(name?: string): S },
    value: Parameters<S['configure']>[0],
  ): S {
    return this.create().configure(value);
  }

  /** The setup of a connection with a name, configured next: `{Driver}.named('reports').configure({ ... })`. */
  static named<S extends { configure(value: never): S }>(
    this: { create(name?: string): S },
    name: string,
  ): Pick<S, 'configure'> {
    const setup = this.create(name);
    return { configure: (value) => setup.configure(value) };
  }

  /**
   * What the driver does with its server: `mixed` for an MQTT client (it publishes and
   * subscribes). A driver that only publishes says `outbound`; a subscriber mounted on it is a
   * developer error at start. Read by `MqttHost` to decide when the connection opens
   * (`connections.start` of `@leyyo/core`).
   */
  static direction: ConnectionDirection = 'mixed';

  /**
   * Whether a connection of the driver opens at start when neither its own `eager` (option or
   * key) nor the area's `_EAGER` key says: off, so it opens on its first use. A memory driver
   * says `true`: it loads no library and opens nothing real, so its `native` reads right after
   * the start; `eager: false` still makes it open on its first use.
   */
  static defaultEager = false;

  /** The name of the connection, unique among the MQTT connections of the process. */
  readonly name: string;
  /** The driver, e.g. `js`. */
  readonly tech: string;
  private readonly _mqttSettings: MqttSettings<O, C>;
  private readonly _mqttLibrary: unknown;
  /** The connection's own hooks, from `.hook(...)` of its setup. */
  private readonly _mqttHooks: HookSet<MqttHook> | undefined;
  private _mqttResolved: O | undefined;
  private _mqttLeyyo: MqttBaseLeyyo<O> | undefined;
  /** The subscribers that receive; a paused one is in `_paused` instead. */
  private readonly _running = new Set<Running>();
  /** The subscribers a command of the hub paused, unsubscribed on the server. */
  private readonly _paused = new Set<Running>();
  /** The message whose handler makes a call: a subscriber that stops itself never waits for itself. */
  private readonly _turns = new AsyncLocalStorage<Turn>();
  private _isClosing = false;
  /** When the connection opened, epoch milliseconds, for the `closed` hook; none while closed. */
  private _mqttOpenedAt: number | undefined;
  /** Whether it was open since the last close (`isReopening`). */
  private _mqttIsReopening = false;
  /** Set by `close`, cleared by the next open: a closed connection gives no endpoint. */
  private _mqttIsClosed = false;
  /** The publisher sides, one per topic template (`DIRECT_TOPIC` without one) or declared topic. */
  private readonly _mqttWriters = new Map<string, MqttWriter>();
  /** Grows with every close: an open that ends after a close closes again. */
  private _mqttEpoch = 0;
  /** The open under way, shared by the callers of `connect` meanwhile. */
  private _mqttOpening: Promise<void> | undefined;
  private _mqttOpenAbort: AbortController | undefined;
  /**
   * Raised when a close gives up on the open under way: a later `connect` starts a new open
   * instead of being refused by one that never settles, and the late end of the old open never
   * touches the state of a newer connection.
   */
  private _mqttGeneration = 0;
  /** The filters stopped lately, and when: their last messages may still be on the way. */
  private readonly _stopped = new Map<string, number>();
  /** The messages no subscriber had a filter for since the last warning, and when that was. */
  private readonly _unmatched = { count: 0, toldAt: -Infinity };
  /** Ends the background tries of the last `resubscribe`: a new session or a close. */
  private _resubscribing: AbortController | undefined;

  /**
   * Takes the driver, the name, where the settings come from, what `.native(...)` gave and the
   * hooks `.hook(...)` gave. Options given in code are checked here; a config when it is read.
   * @throws {DeveloperError} `leyyo.mqtt.invalid-name`, `leyyo.mqtt.invalid-prefix`,
   * `leyyo.mqtt.unsupported-scope`.
   */
  protected constructor(
    tech: string,
    name: string | undefined,
    settings: MqttSettings<O, C>,
    library?: unknown,
    hooks?: HookSet<MqttHook>,
  ) {
    const given = name ?? MQTT_DEFAULT_NAME;
    if (!NAME.test(given)) {
      throw new DeveloperError(
        'leyyo.mqtt.invalid-name',
        `The MQTT connection name "${given}" must be kebab-case`,
        {
          name: given,
          hint: 'Connection names are pool keys, config prefixes (MQTT_JS_<NAME>_*) and metric labels; kebab-case keeps them one form.',
          fix: "Give the setup a kebab-case name: MqttJs.named('devices').configure(...), or MqttJs.create() for main.",
        },
      );
    }
    this.tech = tech;
    this.name = given;
    this._mqttSettings = settings;
    this._mqttLibrary = library;
    this._mqttHooks = hooks;
    if ('options' in settings) {
      this._checkOptions(settings.options);
      this._checkScope(settings.options);
    }
  }

  /**
   * The view of the connection for the packages of leyyo.
   * @internal
   */
  get $leyyo(): MqttBaseLeyyo<O> {
    this._mqttLeyyo ??= {
      options: () => this.resolved(),
      isEager: () => this._isEager(),
      isListening: () => this._areaSettings()?.listeners ?? this.resolved().listeners !== false,
      isPersistent: () => this.hasPersistentSession(),
      library: this._mqttLibrary,
      endpoints: () => this._mqttEndpoints(),
      pauseReaders: (command) => this._pauseReaders(command),
      resumeReaders: (command) => this._resumeReaders(command),
      register: (options) => this._register(options),
    };
    return this._mqttLeyyo;
  }

  /**
   * The options, resolved once: those given in code, or the values of the config, read after the
   * config is loaded. Drivers read them when they open, never in their constructor.
   * @throws {ConfigLoadError}, {DeveloperError} `leyyo.core.config.wrong-config`,
   * `leyyo.mqtt.invalid-prefix`, `leyyo.mqtt.unsupported-scope`.
   */
  protected resolved(): O {
    if (this._mqttResolved === undefined) {
      const read = sourceSettings.read(this._mqttSettings, { area: 'mqtt', name: this.name });
      const options = 'options' in read ? read.options : this.toOptions(read.config);
      this._checkOptions(options);
      if (!('options' in read)) {
        // Options in code were checked at attach; a driver may turn the config's values.
        this._checkScope(options);
      }
      this._mqttResolved = options;
    }
    return this._mqttResolved;
  }

  /**
   * The options of a config: the config itself by default, since the config class implements the
   * options interface (`C` = `O`). A driver whose config differs (`dsr.3.5`) turns it here.
   */
  protected toOptions(values: C): O {
    return values as unknown as O;
  }

  /**
   * Refuses a `connectionScope` the driver does not run, and `eager: true` (option or driver key)
   * with `request`.
   * @throws {DeveloperError} `leyyo.mqtt.unsupported-scope`, `leyyo.mqtt.eager-request`.
   */
  private _checkScope(options: O): void {
    const scope = this._scopeOf(options);
    if (this.connectionScopes.includes(scope)) {
      if (scope === 'request' && options.eager === true) {
        this._refuseEagerRequest('eager');
      }
      return;
    }
    const driver = this.constructor.name;
    throw new DeveloperError(
      'leyyo.mqtt.unsupported-scope',
      `${driver} (${this.name}) does not run with the connection scope ${scope}`,
      {
        connection: this.name,
        driver: this.tech,
        scope,
        scopes: [...this.connectionScopes],
        hint: 'A client per request is for runtimes that forbid reusing a socket across requests (Cloudflare Workers); the drivers of Node.js open one client for the process.',
        fix: `Leave connectionScope out of the options of ${driver} (process), or use a driver that runs per request.`,
      },
    );
  }

  /**
   * Refuses a subscription on a connection of the request scope, as the subscriber pool does: it is
   * held open for longer than the one request its client lives for.
   * @throws {DeveloperError} `leyyo.mqtt.request-inbound`.
   */
  private _checkInboundScope(): void {
    if (this.connectionScope !== 'request') {
      return;
    }
    const driver = this.constructor.name;
    throw new DeveloperError(
      'leyyo.mqtt.request-inbound',
      `${driver} (${this.name}) opens a client per request, so subscribe cannot listen on it`,
      {
        connection: this.name,
        driver: this.tech,
        call: 'subscribe',
        hint: 'A subscription holds its consumer open until it stops; a connection of the request scope closes its client with each request, so the consumer would close with it.',
        fix: `Subscribe on a connection of the process scope (leave connectionScope out of ${this.name}).`,
      },
    );
  }

  /**
   * Refuses opening a request-scoped connection at start: it has no request to belong to.
   * @throws {DeveloperError} `leyyo.mqtt.eager-request`.
   */
  private _refuseEagerRequest(source: 'eager' | 'MQTT_EAGER'): never {
    const driver = this.constructor.name;
    throw new DeveloperError(
      'leyyo.mqtt.eager-request',
      `${driver} (${this.name}) opens a client per request, so it cannot open at start`,
      {
        connection: this.name,
        driver: this.tech,
        source,
        hint: 'A connection of the request scope opens a client for each request and closes it with the request; at start there is no request, so eager has nothing to open.',
        fix:
          source === 'eager'
            ? `Leave eager out of the options and the config of ${driver} (${this.name}), or leave connectionScope out (process).`
            : `Leave MQTT_EAGER out where ${this.name} runs per request, or leave connectionScope out of its options (process).`,
      },
    );
  }

  /**
   * Whether the connection opens at start: `MQTT_EAGER`, else its own `eager`, else the driver's
   * default; never with the request scope, whose client opens per request.
   * @throws {DeveloperError} `leyyo.mqtt.eager-request` for `MQTT_EAGER=true` on a connection of the
   * request scope.
   */
  private _isEager(): boolean {
    const area = this._areaSettings()?.eager;
    const options = this.resolved();
    if (this._scopeOf(options) === 'request') {
      // A client per request never opens at start, whatever the driver's default says.
      if (area === true) {
        this._refuseEagerRequest('MQTT_EAGER');
      }
      return false;
    }
    return (
      area ??
      (options.eager ?? (this.constructor as { defaultEager?: boolean }).defaultEager) === true
    );
  }

  /** The `connectionScope` of the options; `process` without it. */
  private _scopeOf(options: O): MqttConnectionScope {
    return options.connectionScope ?? 'process';
  }

  /** The fields of `values` that have a value; drivers pass only these to their library. */
  protected definedOf<T extends object>(values: T): Partial<T> {
    return Object.fromEntries(
      Object.entries(values).filter(([, value]) => value !== undefined),
    ) as Partial<T>;
  }

  /**
   * The options of `.native(...)` without the fields that the options set too (`dsr.4.3`: the
   * options win), with a warning for each of them that `.native(...)` set. `path` names nested
   * fields in the warning (`connectProperties.`).
   */
  protected nativeWithout<T extends object>(
    library: T,
    keys: Iterable<string>,
    path = '',
  ): Partial<T> {
    const dropped = new Set(keys);
    for (const [key, value] of Object.entries(library)) {
      if (dropped.has(key) && value !== undefined) {
        log.warn('an option of .native(...) is overridden by the options', {
          option: `${path}${key}`,
          mqtt: this.name,
          driver: this.tech,
        });
      }
    }
    return Object.fromEntries(
      Object.entries(library).filter(([key]) => !dropped.has(key)),
    ) as Partial<T>;
  }

  /** What the driver does with its server: the `static direction` of its class. */
  get direction(): ConnectionDirection {
    return (this.constructor as { direction?: ConnectionDirection }).direction ?? 'mixed';
  }

  /**
   * The client of the driver's library, for what Leyyo does not offer. With `connectionScope`
   * `process` it is one object for the process; with `request` it may be the client of the
   * current request only: read it where it is used, never keep it in a field or across requests
   * (Workers refuse a socket of another request).
   * @throws {DeveloperError} `leyyo.mqtt.not-open` before the connection is open.
   */
  abstract get native(): N;

  /**
   * How long the client of the connection lives: `process` (default), one client opened once and
   * shared by every call until shutdown, so `native` is the same object for every call; `request`,
   * one client per request (an edge driver), so `native` belongs to the request that reads it and
   * is never kept beyond it. Read from the options, so after the config is loaded for a config
   * source.
   */
  get connectionScope(): MqttConnectionScope {
    return this._scopeOf(this.resolved());
  }

  /**
   * The connection scopes the driver runs: `process` only; a driver that opens a client per
   * request adds `request`. Asked while the connection is built, so a getter, never a field.
   */
  protected get connectionScopes(): readonly MqttConnectionScope[] {
    return PROCESS_SCOPE;
  }

  /** Whether the connection is open. */
  abstract get isConnected(): boolean;

  /**
   * Whether the connection carries user properties (MQTT 5). Without them, no header is sent or
   * received: the correlation id and the data version are lost, own headers are refused.
   */
  abstract get hasProperties(): boolean;

  /**
   * Whether the connection keeps a persistent session on the server, whose queued messages come as
   * soon as it opens; off unless the driver says otherwise. Reads its options (after the config
   * load).
   */
  protected hasPersistentSession(): boolean {
    return false;
  }

  /**
   * Opens the connection: `MqttHost` calls it at bootstrap for a connection with subscribers or an
   * eager one, else its first call (a publish) does, after the config is loaded. Does nothing when
   * it is open; concurrent calls share one open.
   * @throws {ConfigLoadError} when the config of the connection is missing or wrong (never mapped).
   * @throws {MqttUnavailableError} When the first attempt fails, and the errors of the driver.
   * @throws {MqttTimeoutError} When the open takes longer than `callTimeoutMs`; an open that ends
   * later leaves the connection open.
   * @param signal aborts the open (the deadline of a shared first open, `CONNECTIONS_OPEN_TIMEOUT_MS`
   * of `@leyyo/core`): it fails at once, so the next call opens again, and a client that opens
   * anyway is closed. An open another call began is only no longer waited for.
   */
  async connect(signal?: AbortSignal): Promise<void> {
    if (
      this._isClosing ||
      signal?.aborted === true ||
      this._mqttOpenAbort?.signal.aborted === true
    ) {
      throw new MqttUnavailableError({ connection: this.name, driver: this.tech, op: 'connect' });
    }
    if (this.isConnected) {
      return;
    }
    // A missing or wrong config is the config's error, never one of the server.
    this.resolved();
    const epoch = this._mqttEpoch;
    const given = Promise.withResolvers<never>();
    let begun: Promise<void> | undefined;
    const onAbort = (): void => {
      const error = new MqttUnavailableError({
        connection: this.name,
        driver: this.tech,
        op: 'connect',
      });
      given.reject(error);
      if (begun !== undefined && begun === this._mqttOpening) {
        this._mqttOpenAbort?.abort(error);
        this._abandonOpen();
      }
    };
    signal?.addEventListener('abort', onAbort, { once: true });
    const opened = this.bounded('connect', () => {
      if (epoch !== this._mqttEpoch || this._isClosing || signal?.aborted === true) {
        throw new MqttUnavailableError({ connection: this.name, driver: this.tech, op: 'connect' });
      }
      if (this._mqttOpening === undefined) {
        const controller = new AbortController();
        this._mqttOpenAbort = controller;
        const opening = this._mqttOpen(epoch, this._mqttGeneration, controller.signal).finally(
          () => {
            if (this._mqttOpening === opening) {
              this._mqttOpenAbort = undefined;
              this._mqttOpening = undefined;
            }
          },
        );
        this._mqttOpening = opening;
        begun = opening;
      }
      return this._mqttOpening;
    });
    try {
      await Promise.race([opened, given.promise]);
    } finally {
      signal?.removeEventListener('abort', onAbort);
    }
  }

  /**
   * Opens the driver, then tells the hooks. A connection closed meanwhile (`epoch`), or whose
   * open was aborted (`signal`), is closed again, within `callTimeoutMs`: a late open must not leave a connection behind. When a newer
   * open started or opened since the close gave this one up (`generation`), the late end is left
   * alone with a warning: closing the driver now would close that newer connection.
   */
  private async _mqttOpen(epoch: number, generation: number, signal: AbortSignal): Promise<void> {
    try {
      await this.open(signal);
    } catch (e) {
      if (e instanceof BaseError) {
        throw e;
      }
      throw MqttUnavailableError.from(e, {
        connection: this.name,
        driver: this.tech,
        op: 'connect',
      });
    }
    if (epoch !== this._mqttEpoch || signal.aborted) {
      if (this._isOwnLateOpen(generation)) {
        await this._disconnectWithin(undefined);
      } else {
        log.warn('an abandoned MQTT open settled after a newer connection started', {
          mqtt: this.name,
          driver: this.tech,
        });
      }
      throw new MqttUnavailableError({ connection: this.name, driver: this.tech, op: 'connect' });
    }
    this._mqttOpenedAt = Date.now();
    this._mqttIsReopening = true;
    this._mqttIsClosed = false;
    this._dropRetired();
    sourceHookTool.opened(mqttHooks, {
      area: 'mqtt',
      tech: this.tech,
      name: this.name,
      driver: this,
      settings: this._mqttSettings,
      options: this.resolved(),
      library: this._mqttLibrary,
      own: this._mqttHooks,
    });
  }

  /**
   * Stops the subscribers, aborts the signals of their handlers (`MqttUnavailableError`,
   * `op: 'stop'`), waits for their messages, then closes the connection. The server keeps the
   * subscriptions of a persistent session; a message that comes while closing, or whose handler
   * failed after the close aborted it, is not acknowledged, so the server sends it again to the
   * next session. Called from a handler, it aborts nothing of that handler's subscriber and does
   * not wait for that handler's own subscriber (that would wait for itself): the connection closes
   * while the handler still runs, and its message is not acknowledged either. The driver's close
   * of the connection is given up after `callTimeoutMs` (`0`: no limit), with a warning.
   *
   * Without `timeoutMs` the close waits for every handler being run, each up to its own time limit
   * (`handlerTimeoutMs` and its grace). With `timeoutMs` (the budget of a shutdown) the wait for
   * the handlers takes at most half of it and the driver's close the rest (and never more than
   * `callTimeoutMs`); a subscriber still busy past its half is left behind with a warning, and its
   * messages are not acknowledged, so the server sends them again to the next session.
   * @param timeoutMs the budget of the whole close; none for a close that waits for the handlers.
   */
  async close(timeoutMs?: number): Promise<void> {
    const deadline = timeoutMs === undefined ? undefined : Date.now() + Math.max(1, timeoutMs);
    this._mqttEpoch++;
    this._isClosing = true;
    // A closed connection has no endpoint to read again, until it opens again.
    this._mqttIsClosed = true;
    this._mqttOpenAbort?.abort(
      new MqttUnavailableError({ connection: this.name, driver: this.tech, op: 'connect' }),
    );
    this._abandonOpen();
    this._resubscribing?.abort();
    this._resubscribing = undefined;
    const running = [...this._running, ...this._paused];
    running.forEach((r) => r.resuming?.abort());
    const isFromHandler = running.some((r) => this._isOwnTurn(r));
    // After `_isClosing`: a message whose handler this aborts is never acknowledged (`_handle`).
    running
      .filter((r) => !this._isOwnTurn(r))
      .forEach((r) => {
        this._stopTurns(r);
      });
    const finish = (): void => {
      this._isClosing = false;
      const openedAt = this._mqttOpenedAt;
      if (openedAt !== undefined) {
        this._mqttOpenedAt = undefined;
        sourceHookTool.closed(mqttHooks, {
          area: 'mqtt',
          tech: this.tech,
          name: this.name,
          openedAt,
          own: this._mqttHooks,
        });
      }
    };
    let closing: Promise<void>;
    try {
      // From a handler, its own subscriber's chain holds that handler: never waited for.
      const draining = Promise.allSettled(this._othersChains(running));
      const drainMs =
        timeoutMs === undefined ? undefined : Math.max(1, Math.floor(Math.max(1, timeoutMs) / 2));
      if (drainMs === undefined) {
        await draining;
      } else if (await timeLimits.outlasts(draining, drainMs)) {
        running
          .filter((r) => !this._isOwnTurn(r))
          .forEach((r) => {
            r.abandoned = true;
          });
        log.warn('MQTT subscribers did not drain before shutdown', { mqtt: this.name, drainMs });
      }
      this._paused.forEach((r) => {
        this._dropHeld(r, 'closed');
      });
      this._running.clear();
      this._paused.clear();
      this._mqttIsReopening = false;
      closing = this._disconnectWithin(deadline).finally(finish);
    } catch (e) {
      finish();
      throw e;
    }
    if (isFromHandler) {
      // A client whose end waits for the packet in hand (MQTT.js) would wait for this handler:
      // the close is begun, not waited for; the driver forgets its client at once, and a failure
      // of the close is logged.
      closing.catch((e: unknown) => {
        log.warn('an MQTT connection closed from its own handler did not close', e, {
          mqtt: this.name,
          driver: this.tech,
        });
      });
      return;
    }
    await closing;
  }

  /**
   * Gives up the open under way, aborted by a close: a later `connect` starts a new one instead
   * of waiting for, or being refused by, an open that may never settle.
   */
  private _abandonOpen(): void {
    if (this._mqttOpening === undefined) {
      return;
    }
    this._mqttOpening = undefined;
    this._mqttOpenAbort = undefined;
    this._mqttGeneration++;
  }

  /**
   * Whether the late end of the open of `generation` may close the driver: it is the current
   * attempt, or no newer open started or opened since it was given up.
   */
  private _isOwnLateOpen(generation: number): boolean {
    return (
      generation === this._mqttGeneration ||
      (this._mqttOpening === undefined && this._mqttOpenedAt === undefined)
    );
  }

  /** `MQTT_EAGER` and `MQTT_LISTENERS`, once the config is loaded. */
  private _areaSettings(): MqttConfig | undefined {
    return config.isLoaded ? config.get(MqttConfig) : undefined;
  }

  /**
   * Closes the driver's connection within `callTimeoutMs` (`dsr.10.3`) and the rest of the close's
   * budget (`deadline`), whichever ends first: a close that waits on a half-open socket would hold
   * the shutdown until SIGKILL. Past the limit the driver's close is aborted and given up with one
   * warning; the driver forgot its client already, so a later `connect` opens a new one. A
   * connection whose options were never read (never opened) and `callTimeoutMs: 0` have no limit
   * of their own.
   */
  private async _disconnectWithin(deadline: number | undefined): Promise<void> {
    const callTimeoutMs =
      this._mqttResolved === undefined
        ? 0
        : (this._mqttResolved.callTimeoutMs ?? DEFAULT_CALL_TIMEOUT_MS);
    const limits = [
      ...(callTimeoutMs > 0 ? [callTimeoutMs] : []),
      ...(deadline === undefined ? [] : [Math.max(1, deadline - Date.now())]),
    ];
    const controller = new AbortController();
    const disconnecting = this.disconnect(controller.signal);
    if (limits.length === 0) {
      await disconnecting;
      return;
    }
    const limitMs = Math.min(...limits);
    if (await timeLimits.outlasts(disconnecting, limitMs)) {
      controller.abort(
        new MqttTimeoutError({
          connection: this.name,
          driver: this.tech,
          op: 'close',
          timeoutMs: limitMs,
        }),
      );
      void disconnecting.catch(() => undefined);
      log.warn(
        'an MQTT connection did not close within callTimeoutMs or the shutdown budget; the close is given up',
        {
          mqtt: this.name,
          driver: this.tech,
          timeoutMs: limitMs,
        },
      );
      return;
    }
    await disconnecting;
  }

  /**
   * The health check of the connection (`inf.8.2`): the connection is open and the server answers
   * the driver's question (`sendPing`: a round trip that changes nothing), within `callTimeoutMs`.
   * @throws {MqttUnavailableError} When it is not open, or the server does not answer in time.
   */
  async ping(): Promise<void> {
    await this._run('ping', (signal) => this.sendPing(signal));
  }

  /**
   * The subscribers of this pod on the connection and how they are doing, for its health check. A
   * subscriber is alive while it takes messages, whether or not its handler runs; one paused by
   * the hub is not down. MQTT keeps no backlog a client can read, so nothing waiting is read.
   */
  subscribers(): readonly MqttSubscriberState[] {
    const stateOf = (running: Running, status: SubscriberStatus): MqttSubscriberState => ({
      filters: running.filters,
      ...(running.group === undefined ? {} : { group: running.group }),
      status,
      handling: running.turn === undefined ? 0 : 1,
    });
    return [
      ...[...this._running].map((r) =>
        stateOf(r, r.isStarting ? 'starting' : r.isLost ? 'down' : 'running'),
      ),
      // Paused with no pause holding it: its resume failed and is tried again in the background.
      ...[...this._paused].map((r) =>
        stateOf(r, this._pauseOf(r) === undefined ? 'down' : 'paused'),
      ),
    ];
  }

  /**
   * Runs one call of the driver within `callTimeoutMs` (`dsr.10.3`). Past it the call's `signal`
   * is aborted (for a library that takes one) and the call fails with `MqttTimeoutError`; what it
   * still answers later goes to `onLate`, and a late failure is dropped.
   * @param op the name of the call, for the error.
   * @throws {MqttTimeoutError} When the call took longer.
   */
  protected async bounded<T>(
    op: string,
    work: (signal: AbortSignal) => Promise<T>,
    onLate?: (value: T) => Promise<void> | void,
  ): Promise<T> {
    const timeoutMs = this.resolved().callTimeoutMs ?? DEFAULT_CALL_TIMEOUT_MS;
    const controller = new AbortController();
    const running = Promise.resolve().then(() => work(controller.signal));
    if (timeoutMs === 0) {
      return running;
    }
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      const first = await Promise.race([
        running.then((value) => ({ value })),
        new Promise<typeof LATE>((resolve) => {
          timer = setTimeout(() => {
            resolve(LATE);
          }, timeoutMs);
        }),
      ]);
      if (first !== LATE) {
        return first.value;
      }
    } finally {
      clearTimeout(timer);
    }
    const error = new MqttTimeoutError({ connection: this.name, driver: this.tech, op, timeoutMs });
    controller.abort(error);
    running
      .then(
        (value) => onLate?.(value),
        () => undefined,
      )
      .catch((e: unknown) => {
        log.warn('what a timed-out MQTT call made later could not be undone', e, {
          mqtt: this.name,
          driver: this.tech,
          op,
        });
      });
    throw error;
  }

  /**
   * Waits until every subscriber handled the messages it received so far. Called from a handler,
   * it does not wait for that handler's own subscriber (that would wait for itself).
   */
  async drain(): Promise<void> {
    await Promise.all(this._othersChains([...this._running, ...this._paused]));
  }

  /**
   * The chains to wait for: all but the one of the subscriber whose handler calls (its chain holds
   * that handler, so waiting for it would wait for itself until the handler's time limit).
   */
  private _othersChains(runnings: readonly Running[]): Promise<void>[] {
    return runnings.filter((r) => !this._isOwnTurn(r)).map((r) => r.chain);
  }

  /**
   * Publishes one message to a topic. The topic (or the template) may be given by its policy
   * (`MessagingPolicy` of `@leyyo/core`); a service outside its writers is warned about once, the
   * message still goes.
   * @throws {DeveloperError} `leyyo.mqtt.invalid-topic`, `leyyo.mqtt.reserved-header`,
   * `leyyo.mqtt.no-properties`, `leyyo.mqtt.invalid-data`, `leyyo.mqtt.invalid-data-version`.
   * @throws {MqttMessageTooLargeError} When the message is over the limit of the server.
   * @throws {MqttUnavailableError} When the server does not take it.
   */
  async publish<D>(topic: MessagingTarget, input: MqttPublishInput<D>): Promise<void> {
    if (mqttRelay.isActive) {
      // An isolated worker publishes through the main thread's open connection (common-1463).
      await mqttRelay.publish(this.name, topic, input);
      return;
    }
    const name = typeof topic === 'string' ? topic : topic.target;
    mqttTopic.assertTopic(name);
    const { template } = input;
    // The reported target: the template, else the policy of a concrete topic, else `(direct)`.
    const reported = template ?? (typeof topic === 'string' ? undefined : topic);
    const target =
      reported === undefined
        ? DIRECT_TOPIC
        : typeof reported === 'string'
          ? reported
          : reported.target;
    if (template !== undefined) {
      mqttTopic.assertTopic(target);
    }
    if (typeof reported === 'object') {
      messagingPolicyTool.warnUsed('mqtt', reported, 'writer');
    }
    const message = this._wire(input, target === DIRECT_TOPIC ? name : target);
    await this._run('publish', () => this.send(this._wirePrefix() + name, message));
    mqttMetrics.published(this.name, target);
    this._writerOf(target, reported).marker();
  }

  /**
   * Declares that the service publishes to a topic or a template (`devices/{deviceId}/commands`),
   * by itself or by its policy, before its first message: the central application learns of the
   * publisher at start (`@PublishTopic` does it at bootstrap).
   * @throws {DeveloperError} `leyyo.mqtt.invalid-topic`, and `leyyo.core.messaging.not-allowed`
   * when the service is not among the writers of the policy.
   */
  declare(topic: MessagingTarget): void {
    const name = messagingPolicyTool.nameOf(topic);
    mqttTopic.assertTopic(name);
    messagingPolicyTool.checkDeclared('mqtt', topic, 'writer');
    // Kept with the writer of the topic, so a hook attached later still learns of it.
    const writer = this._writerOf(name, topic);
    writer.isDeclared = true;
    // As declared, also when a publish made the writer first (then without the policy).
    writer.reported = topic;
    messagingHookTool.declared(mqttHooks, this._writerEndpoint(name, topic));
  }

  /**
   * Removes the retained message of a topic (by itself or by its policy): an empty retained
   * message. The broker forwards it to the current subscribers; the connection skips it, so
   * handlers never see it. In an isolated worker it goes to the main thread's connection of the
   * same name (relay `leyyo.mqtt.clear-retained`), which makes it and answers its error.
   * @throws {DeveloperError} `leyyo.mqtt.invalid-topic`.
   * @throws {MqttUnavailableError} When the server does not take it.
   */
  async clearRetained(target: MessagingTarget): Promise<void> {
    if (mqttRelay.isActive) {
      // An isolated worker removes it through the main thread's open connection (common-1683).
      await mqttRelay.clearRetained(this.name, target);
      return;
    }
    const topic = messagingPolicyTool.nameOf(target);
    mqttTopic.assertTopic(topic);
    messagingPolicyTool.warnUsed('mqtt', target, 'writer');
    const message: MqttWireOutgoing = {
      payload: Buffer.alloc(0),
      qos: 1,
      retain: true,
      contentType: CONTENT_TYPES.binary,
      headers: {},
    };
    await this._run('publish', () => this.send(this._wirePrefix() + topic, message));
  }

  /**
   * Starts a subscriber of filters, given by themselves or by their policy.
   * @throws {DeveloperError} `leyyo.mqtt.no-filters`, `leyyo.mqtt.invalid-filter`,
   * `leyyo.core.messaging.not-allowed` for a policy whose readers leave the service out,
   * `leyyo.mqtt.invalid-group`, `leyyo.mqtt.duplicate-filter` for a filter another subscriber of
   * the connection has, `leyyo.mqtt.request-inbound` on a connection of the request scope.
   * @throws {MqttUnavailableError} When the server does not take it.
   */
  async subscribe<D>(options: MqttSubscribeOptions<D>): Promise<MqttSubscription> {
    const registration = this._register(options as MqttSubscribeOptions);
    try {
      await registration.subscribe();
    } catch (e) {
      registration.cancel();
      throw e;
    }
    return registration.subscription;
  }

  /**
   * Registers a subscriber on this side, without telling the server (`$leyyo.register`). It takes
   * the messages that match it at once: a retained one may come before the subscribe returns, the
   * queue of a persistent session as soon as the connection opens. A pause of the hub that holds
   * one of its filters registers it paused.
   */
  private _register(options: MqttSubscribeOptions): MqttRegistration {
    this._checkInboundScope();
    const targets: readonly MessagingTarget[] = Array.isArray(options.filters)
      ? (options.filters as readonly MessagingTarget[])
      : [options.filters as MessagingTarget];
    const filters = targets.map((t) => messagingPolicyTool.nameOf(t));
    if (filters.length === 0) {
      throw new DeveloperError(
        'leyyo.mqtt.no-filters',
        `A subscriber of MQTT ${this.name} takes at least a filter`,
        {
          connection: this.name,
          driver: this.tech,
          hint: 'A subscription without a filter would receive nothing; the server refuses an empty SUBSCRIBE.',
          fix: "Pass one filter or more: mqtt.subscribe({ filters: 'devices/+/telemetry', handler }).",
        },
      );
    }
    filters.forEach((f) => {
      mqttTopic.assertFilter(f);
    });
    targets.forEach((t) => {
      messagingPolicyTool.checkDeclared('mqtt', t, 'reader');
    });
    const { group } = options;
    if (group !== undefined && !NAME.test(group)) {
      throw new DeveloperError(
        'leyyo.mqtt.invalid-group',
        `The shared group "${group}" of MQTT ${this.name} must be kebab-case`,
        {
          connection: this.name,
          driver: this.tech,
          group,
          hint: 'The group becomes a topic level ($share/<group>/...); kebab-case keeps it free of /, + and #.',
          fix: "Name the group in kebab-case: { group: 'telemetry-writer' }, or leave group out for a plain subscription.",
        },
      );
    }
    const taken = new Set([...this._running, ...this._paused].flatMap((r) => r.filters));
    for (const filter of filters) {
      if (taken.has(filter) || filters.indexOf(filter) !== filters.lastIndexOf(filter)) {
        throw new DeveloperError(
          'leyyo.mqtt.duplicate-filter',
          `A filter is subscribed twice on MQTT ${this.name}`,
          {
            connection: this.name,
            driver: this.tech,
            filter,
            hint: 'One filter has one subscriber per connection, or the server would deliver each message once for both.',
            fix: 'Subscribe the filter once and handle it in one place, or use another connection; several pods share it with { group }.',
          },
        );
      }
    }
    this._checkHandlerTimeout(options.handlerTimeoutMs);
    const qos = options.qos ?? 1;
    const share = group === undefined ? '' : `$share/${group}/`;
    // The endpoints of the subscriber, reported to the hooks (`docs/hooks.md`, section 7): the
    // filters as given, never the topics received, which may name a device.
    const readers = new Map<string, () => void>();
    const endpoints: MessagingEndpointInput[] = [];
    targets.forEach((t) => {
      const filter = messagingPolicyTool.nameOf(t);
      const policy = messagingPolicyTool.policyOf(t);
      const endpoint = {
        area: 'mqtt',
        tech: this.tech,
        source: this.name,
        role: 'reader',
        target: filter,
        isPattern: filter.split('/').some((i) => i === '+' || i === '#'),
        ...(group === undefined ? {} : { group }),
        mode: group === undefined ? 'broadcast' : 'shared',
        ...(options.reason === undefined ? {} : { reason: options.reason }),
        details: { qos },
        ...(policy === undefined ? {} : { policy }),
        own: this._mqttHooks,
      } as const;
      messagingHookTool.declared(mqttHooks, endpoint);
      readers.set(filter, messagingHookTool.observer(mqttHooks, endpoint));
      endpoints.push(endpoint);
    });
    const wire = filters.map((f) => ({ filter: share + this._wirePrefix() + f, qos }));
    const running: Running = {
      id: this._subscriptionIdOf(wire),
      filters,
      wire,
      group,
      format: options.format ?? 'json',
      handlerTimeoutMs: options.handlerTimeoutMs,
      handler: options.handler,
      readers,
      endpoints,
      chain: Promise.resolve(),
      abandoned: false,
      pending: 0,
      isFullTold: false,
      held: [],
      turn: undefined,
      isStarting: false,
      isLost: false,
      stopping: new AbortController(),
    };
    // A pause of the hub that holds one of its filters: it starts paused, unknown to the server.
    const held = this._pauseOf(running);
    if (held === undefined) {
      this._running.add(running);
    } else {
      this._paused.add(running);
      this._tellPaused(running, held, true);
    }
    const subscription: MqttSubscription = {
      filters,
      group,
      stop: async () => {
        // From its own handler the chain holds that handler: waiting for it would wait for itself
        // until the handler's time limit (and abort it), while the message stays unacknowledged.
        const isOwn = this._isOwnTurn(running);
        running.resuming?.abort();
        if (!isOwn && (this._paused.has(running) || this._running.has(running))) {
          this._stopTurns(running);
        }
        this._noteStopped(running.filters);
        if (this._paused.delete(running)) {
          this._dropHeld(running, 'stopped');
          if (!isOwn) {
            await running.chain;
          }
        } else if (this._running.delete(running)) {
          try {
            if (this.isConnected) {
              await this.bounded('unsubscribe', () => this.unsubscribeWire(running.wire));
            }
          } finally {
            if (!isOwn) {
              await running.chain;
            }
          }
        }
      },
    };
    return {
      subscription,
      subscribe: async () => {
        if (!this._running.has(running)) {
          // Paused (it subscribes on its resume), stopped or forgotten by a close.
          return;
        }
        running.isStarting = true;
        try {
          await this._run(
            'subscribe',
            () => this.subscribeWire(running.wire, running.id),
            () => this._unsubscribeLate(running),
          );
        } finally {
          running.isStarting = false;
        }
      },
      cancel: () => {
        this._noteStopped(running.filters);
        this._running.delete(running);
        this._paused.delete(running);
      },
    };
  }

  /**
   * Takes a message the driver received; resolves once every subscriber it matched handled it, so
   * the driver acknowledges it then. Never rejects.
   */
  protected receive(wire: MqttWireIncoming): Promise<void> {
    if (this._isClosing) {
      // Never acknowledged: the server sends it again to the next session.
      return new Promise(() => undefined);
    }
    const prefix = this._wirePrefix();
    if (!wire.topic.startsWith(prefix)) {
      this._tellUnmatched(wire.topic);
      return Promise.resolve();
    }
    const topic = wire.topic.slice(prefix.length);
    const handled: Promise<void>[] = [];
    let isMatched = false;
    const ids = this._namedIdsOf(wire.subscriptionIds, topic);
    // A message the server sent before it took the unsubscribe of a pause is kept for the resume,
    // never dropped. It is acknowledged now: a client that holds a message unacknowledged (MQTT.js
    // handles one packet after the other) would stop taking the messages of every subscriber.
    for (const running of this._paused) {
      if (ids !== undefined && !ids.includes(running.id)) {
        continue;
      }
      const filter = running.filters.find((f) => mqttTopic.matches(f, topic));
      if (filter !== undefined) {
        isMatched = true;
        if (running.held.length < MAX_HELD) {
          running.held.push({ topic, filter, wire });
        } else {
          log.warn('a paused MQTT subscriber holds too many messages; one is dropped', {
            mqtt: this.name,
            driver: this.tech,
            filter,
            held: MAX_HELD,
          });
        }
      }
    }
    for (const running of this._running) {
      // A server sends overlapping subscriptions a copy each, or one copy naming them all.
      if (ids !== undefined && !ids.includes(running.id)) {
        continue;
      }
      const filter = running.filters.find((f) => mqttTopic.matches(f, topic));
      if (filter !== undefined) {
        isMatched = true;
        running.readers.get(filter)?.();
        if (running.pending >= (this.resolved().maxPending ?? DEFAULT_MAX_PENDING)) {
          this._dropFull(running, filter);
          continue;
        }
        handled.push(this._enqueue(running, topic, filter, wire));
      }
    }
    if (!isMatched) {
      this._tellUnmatched(topic);
    }
    return Promise.all(handled).then(() => undefined);
  }

  /**
   * Counts a message no subscriber has a filter for, and warns: at once, then at most once a
   * minute. It is acknowledged and lost, since a message left without an acknowledgement would
   * hold the connection. A persistent session does this after a deploy that removed or changed a
   * filter, its prefix or its group: the server still has the old subscription. The last messages
   * of a filter stopped just now are left out.
   */
  private _tellUnmatched(topic: string): void {
    const now = performance.now();
    for (const [filter, at] of this._stopped) {
      if (now - at < STOPPED_GRACE_MS && mqttTopic.matches(filter, topic)) {
        return;
      }
    }
    mqttMetrics.received(this.name, UNMATCHED_FILTER, 'unmatched');
    this._unmatched.count++;
    if (now - this._unmatched.toldAt < UNMATCHED_EVERY_MS) {
      return;
    }
    const { count } = this._unmatched;
    this._unmatched.count = 0;
    this._unmatched.toldAt = now;
    log.warn('MQTT messages came for no subscriber and were lost', {
      mqtt: this.name,
      driver: this.tech,
      count,
      topic,
      hint: 'A persistent session keeps the subscriptions of an earlier deploy: a filter, its prefix or its group was removed or changed, and the server still sends its messages here.',
      fix: "Name the old filter as the server has it in retiredFilters of the connection, e.g. retiredFilters: ['$share/workers/jobs/#']; the next open unsubscribes it.",
    });
  }

  /** Remembers the filters of a subscriber that stops, and forgets those stopped before long. */
  private _noteStopped(filters: readonly string[]): void {
    const now = performance.now();
    for (const [filter, at] of this._stopped) {
      if (now - at >= STOPPED_GRACE_MS) {
        this._stopped.delete(filter);
      }
    }
    filters.forEach((f) => this._stopped.set(f, now));
  }

  /**
   * Unsubscribes `retiredFilters` from a persistent session; a filter subscribed now stays. Not
   * waited for: the server's answer comes behind the messages the session queued.
   */
  private _dropRetired(): void {
    const current = new Set(
      [...this._running, ...this._paused].flatMap((r) => r.wire.map((w) => w.filter)),
    );
    const retired = (this.resolved().retiredFilters ?? []).filter((f) => !current.has(f));
    if (retired.length === 0 || !this.hasPersistentSession()) {
      return;
    }
    this.bounded('unsubscribe', () =>
      this.unsubscribeWire(retired.map((filter) => ({ filter, qos: 0 }))),
    ).then(
      () => {
        log.info('retired MQTT filters were unsubscribed', { mqtt: this.name, filters: retired });
      },
      (e: unknown) => {
        log.warn('retired MQTT filters could not be unsubscribed; the next open tries again', e, {
          mqtt: this.name,
          filters: retired,
        });
      },
    );
  }

  /**
   * The subscription identifiers a message goes to: those the server gave, when each names a
   * subscriber of this connection whose filter matches the topic; `undefined` (every subscriber
   * whose filter matches) without them, or when one names none. A persistent session may queue a
   * message for an id of an earlier deploy (a filter changed, or a collision took another id):
   * matched by its filters, never acknowledged without a handler. A copy the server sent for such
   * an old id may then reach a subscriber that gets its own copy too, as at-least-once allows.
   */
  private _namedIdsOf(
    ids: readonly number[] | undefined,
    topic: string,
  ): readonly number[] | undefined {
    if (ids === undefined) {
      return undefined;
    }
    const all = [...this._running, ...this._paused];
    const isKnown = (id: number): boolean =>
      all.some((r) => r.id === id && r.filters.some((f) => mqttTopic.matches(f, topic)));
    return ids.every(isKnown) ? ids : undefined;
  }

  /**
   * Puts a message at the end of a subscriber's chain, counted in `pending` until it is handled.
   * Resolves once it is handled, when the driver acknowledges it; never for a message whose
   * handler a close aborted, so the server sends it again to the next session.
   */
  private _enqueue(
    running: Running,
    topic: string,
    filter: string,
    wire: MqttWireIncoming,
  ): Promise<void> {
    running.pending++;
    const handled = running.chain.then(() =>
      running.abandoned ? true : this._handle(running, topic, filter, wire),
    );
    running.chain = handled
      .then(() => undefined)
      .finally(() => {
        running.pending--;
      });
    return running.chain.then(async () =>
      (await handled) || running.abandoned ? new Promise<void>(() => undefined) : undefined,
    );
  }

  /**
   * Drops a message for a subscriber that holds `maxPending` already: acknowledged without its
   * handler, counted as `dropped`, a warning the first time and debug lines after it.
   */
  private _dropFull(running: Running, filter: string): void {
    mqttMetrics.received(this.name, filter, 'dropped');
    const context = {
      mqtt: this.name,
      driver: this.tech,
      filter,
      maxPending: this.resolved().maxPending ?? DEFAULT_MAX_PENDING,
    };
    if (running.isFullTold) {
      log.debug('an MQTT message was dropped: its subscriber holds too many', context);
      return;
    }
    running.isFullTold = true;
    log.warn('an MQTT subscriber holds too many messages; the next ones are dropped', {
      ...context,
      hint: 'Its handler is slower than the messages come; raise maxPending, speed up the handler or share the filter with a group.',
    });
  }

  /**
   * Whether the caller runs inside the handler of the subscriber's current message: a call of that
   * handler, not one it left behind after it ended or timed out.
   */
  private _isOwnTurn(running: Running): boolean {
    const turn = this._turns.getStore();
    return turn?.running === running && running.turn === turn;
  }

  /**
   * Unsubscribes a subscriber whose subscribe timed out but that the server took later, unless it
   * runs again meanwhile.
   */
  private async _unsubscribeLate(running: Running): Promise<void> {
    if (!this._running.has(running) && this.isConnected) {
      await this.bounded('unsubscribe', () => this.unsubscribeWire(running.wire));
    }
  }

  /** The pause of the hub that holds one of the subscriber's filters, when one does. */
  private _pauseOf(running: Running): MessagingReaderCommand | undefined {
    for (const endpoint of running.endpoints) {
      const held = messagingCommandTool.pauseOf('mqtt', endpoint);
      if (held !== undefined) {
        return held;
      }
    }
    return undefined;
  }

  /**
   * Pauses the subscribers the command names: their filters are unsubscribed on the server, then
   * the messages already received are handled. A subscriber of several filters pauses as a whole.
   */
  private async _pauseReaders(command: MessagingReaderCommand): Promise<void> {
    // A pause ends the tries of a failed resume; the next resume begins them again.
    for (const running of this._paused) {
      if (running.endpoints.some((e) => messagingCommandTool.matches(command, e))) {
        running.resuming?.abort();
      }
    }
    for (const running of [...this._running]) {
      if (!running.endpoints.some((e) => messagingCommandTool.matches(command, e))) {
        continue;
      }
      // Out of `_running` first: a message the server sends before it takes the unsubscribe is
      // kept for the resume (`receive`).
      this._running.delete(running);
      this._paused.add(running);
      try {
        if (this.isConnected) {
          await this.bounded('unsubscribe', () => this.unsubscribeWire(running.wire));
        }
      } catch (e) {
        log.error('an MQTT subscriber could not be unsubscribed to pause it', e, {
          mqtt: this.name,
          driver: this.tech,
          filters: running.filters,
        });
      }
      await running.chain;
      this._tellPaused(running, command, true);
    }
  }

  /**
   * Subscribes again the paused subscribers the command names, with the same filters, QoS, group
   * and subscription identifier, when no other pause holds them. One the server refuses is logged,
   * stays paused and is tried again in the background with a growing wait (`_retryResume`), so it
   * never stays paused once nothing holds it; the others still resume.
   */
  private async _resumeReaders(command: MessagingReaderCommand): Promise<void> {
    for (const running of [...this._paused]) {
      if (!running.endpoints.some((e) => messagingCommandTool.matches(command, e))) {
        continue;
      }
      const result = await this._tryResume(running, command);
      if (result !== undefined) {
        log.error('an MQTT subscriber could not be subscribed again to resume it', result, {
          mqtt: this.name,
          driver: this.tech,
          filters: running.filters,
        });
        this._retryResume(running, command);
      }
    }
  }

  /**
   * One try to subscribe a paused subscriber again: `undefined` when it runs or need not (it is not
   * paused, stopped, or a pause holds it), otherwise why it could not. It stays paused then.
   */
  private async _tryResume(running: Running, command: MessagingReaderCommand): Promise<unknown> {
    if (!this._paused.has(running) || this._pauseOf(running) !== undefined) {
      return undefined;
    }
    this._paused.delete(running);
    // Added before the server knows it: a retained message may come before the call returns.
    this._running.add(running);
    running.isStarting = true;
    try {
      await this._run(
        'subscribe',
        () => this.subscribeWire(running.wire, running.id),
        () => this._unsubscribeLate(running),
      );
    } catch (e) {
      // Still paused, unless it was stopped or the connection closed meanwhile.
      if (this._running.delete(running)) {
        this._paused.add(running);
      }
      return (
        e ?? new MqttUnavailableError({ connection: this.name, driver: this.tech, op: 'subscribe' })
      );
    } finally {
      running.isStarting = false;
    }
    running.isLost = false;
    // What came while it paused goes first, in the order it came.
    for (const { topic, filter, wire } of running.held.splice(0)) {
      running.readers.get(filter)?.();
      // Acknowledged when it came (`receive`): nothing waits for it.
      void this._enqueue(running, topic, filter, wire);
    }
    this._tellPaused(running, command, false);
    return undefined;
  }

  /**
   * Tries to subscribe again a subscriber whose resume failed, in the background, with the growing
   * wait of `RESUME_RETRY` (`@leyyo/util-retry`), until the server takes it, a pause holds it, it is
   * stopped or the connection closes. Each failure is logged.
   */
  private _retryResume(running: Running, command: MessagingReaderCommand): void {
    if (running.resuming !== undefined && !running.resuming.signal.aborted) {
      return;
    }
    const controller = new AbortController();
    running.resuming = controller;
    const signal = controller.signal;
    // Read anew after every await: the compiler would narrow `signal.aborted`.
    const isStopped = (): boolean => signal.aborted;
    void (async () => {
      for (let failures = 1; !isStopped(); failures++) {
        await retryTool.wait(retryTool.delayOf(RESUME_RETRY, failures), signal);
        if (isStopped()) {
          return;
        }
        let result: unknown;
        try {
          result = await this._tryResume(running, command);
        } catch (e) {
          result = e;
        }
        if (result === undefined) {
          if (this._running.has(running)) {
            log.info('a paused MQTT subscriber was subscribed again', {
              mqtt: this.name,
              driver: this.tech,
              filters: running.filters,
            });
          }
          return;
        }
        if (isStopped()) {
          return;
        }
        log.warn(
          'an MQTT subscriber could not be subscribed again to resume it; trying later',
          result,
          {
            mqtt: this.name,
            driver: this.tech,
            filters: running.filters,
            failures,
          },
        );
      }
    })().finally(() => {
      if (running.resuming === controller) {
        running.resuming = undefined;
      }
    });
  }

  /**
   * Whether the connection was open before, since its last close: the client `open` made then
   * replaces a lost one, also when a failed try in between gave that one up already, so the server
   * may know none of the running subscribers and the driver calls `resubscribe`.
   */
  protected get isReopening(): boolean {
    return this._mqttIsReopening;
  }

  /**
   * Subscribes every running subscriber again, with its filters and subscription identifier. A
   * driver calls it when the server knows none of them: a new session after a reconnect
   * (`sessionPresent` false), or a new client in place of one that was lost. A subscriber the
   * server refuses is logged and tried again in the background, with a doubling wait (1 s up to
   * 30 s), each failure logged, until the server takes it, it stops or pauses, or the connection
   * closes; a later call (another new session) ends those tries and starts over.
   */
  protected async resubscribe(): Promise<void> {
    this._resubscribing?.abort();
    const controller = new AbortController();
    this._resubscribing = controller;
    const refused: Running[] = [];
    for (const running of [...this._running]) {
      try {
        await this.bounded('subscribe', () => this.subscribeWire(running.wire, running.id));
        running.isLost = false;
      } catch (e) {
        log.error('an MQTT subscriber could not be subscribed again', e, {
          mqtt: this.name,
          driver: this.tech,
          filters: running.filters,
        });
        running.isLost = true;
        refused.push(running);
      }
    }
    for (const running of refused) {
      void this._resubscribeLater(running, controller.signal);
    }
  }

  /**
   * Tries a refused subscriber again in the background until the server takes it, it no longer
   * runs (stopped, paused) or `signal` aborts (a close, a new session).
   */
  private async _resubscribeLater(running: Running, signal: AbortSignal): Promise<void> {
    try {
      await retryTool.run(
        async () => {
          if (signal.aborted || !this._running.has(running)) {
            return;
          }
          if (!this.isConnected) {
            throw new MqttUnavailableError({
              connection: this.name,
              driver: this.tech,
              op: 'subscribe',
            });
          }
          await this.bounded(
            'subscribe',
            () => this.subscribeWire(running.wire, running.id),
            () => this._unsubscribeLate(running),
          );
          running.isLost = false;
        },
        {
          ...RESUBSCRIBE_RETRY,
          signal,
          onRetry: ({ attempt, error, delayMs }) => {
            log.error(
              'an MQTT subscriber could not be subscribed again; it is tried again',
              error,
              {
                mqtt: this.name,
                driver: this.tech,
                filters: running.filters,
                attempt,
                delayMs,
              },
            );
          },
        },
      );
    } catch {
      // Only an abort ends the tries (a close or a new session); each failure was logged.
    }
  }

  /**
   * Aborts the signals of a subscriber's handlers, the one running and those of the messages it
   * holds (`MqttUnavailableError`, `op: 'stop'`), so a stop or a close does not wait for their
   * whole time limit. Never for the subscriber whose own handler stops it or closes the
   * connection: that handler asked for it and ends by itself.
   */
  private _stopTurns(running: Running): void {
    running.stopping.abort(
      new MqttUnavailableError({ connection: this.name, driver: this.tech, op: 'stop' }),
    );
  }

  /** Forgets the messages a paused subscriber kept, logged once when there were any. */
  private _dropHeld(running: Running, why: 'stopped' | 'closed'): void {
    const count = running.held.splice(0).length;
    if (count > 0) {
      log.warn('a paused MQTT subscriber ended; the messages kept for its resume are dropped', {
        mqtt: this.name,
        driver: this.tech,
        filters: running.filters,
        count,
        why,
      });
    }
  }

  /** Reports the new state of every filter of a subscriber. */
  private _tellPaused(running: Running, command: MessagingReaderCommand, isPaused: boolean): void {
    const change = {
      ...(command.reason === undefined ? {} : { reason: command.reason }),
      ...(command.by === undefined ? {} : { by: command.by }),
    };
    for (const endpoint of running.endpoints) {
      if (isPaused) {
        messagingHookTool.paused(mqttHooks, endpoint, change);
      } else {
        messagingHookTool.resumed(mqttHooks, endpoint, change);
      }
    }
  }

  /**
   * The error class of an error of the library: `MqttQuotaError` (429) for a call the server
   * throttled or a limit it reached, `MqttTimeoutError` (504) for a call that ran out of time
   * (`dsr.10.2`), `MqttAuthenticationError` (500) for refused credentials or grants. `undefined` (and a driver without it) is `MqttUnavailableError`, the only class
   * that marks an optional connection down (`dsr.10.1`). Not asked for a failed ping: the ping
   * tells whether the server answers, so any failure of it is `MqttUnavailableError`.
   */
  protected errorClassOf?(e: unknown): MqttErrorClass | undefined;

  /**
   * The error of the connection for an error of `op`: an error of the org stays as it is, any other
   * becomes the class of `errorClassOf` (`MqttUnavailableError` for a ping), with the error as its
   * cause.
   */
  protected mapError(e: unknown, op: string): BaseError {
    if (e instanceof BaseError) {
      return e;
    }
    const cls = (op === 'ping' ? undefined : this.errorClassOf?.(e)) ?? MqttUnavailableError;
    return cls.from(e, { connection: this.name, driver: this.tech, op });
  }

  /**
   * Opens the connection from the resolved options; fails when the first attempt fails. A driver
   * loads its library here (`await import(...)`, types with `import type`), so an application
   * whose connection never opens never loads it. On abort, release any client created during open.
   */
  protected abstract open(signal?: AbortSignal): Promise<void>;
  /**
   * Asks the server one cheap question for the health check (`ping`): a round trip that changes
   * nothing (`inf.3.4`); `signal` aborts it past `callTimeoutMs`. A driver whose server is in the
   * process answers at once.
   */
  protected abstract sendPing(signal: AbortSignal): Promise<void>;
  /** Sends a message; one over the server's limit is a `MqttMessageTooLargeError`. */
  protected abstract send(topic: string, message: MqttWireOutgoing): Promise<void>;
  /**
   * Subscribes to filters, with the subscription identifier on MQTT 5 (the server names it in the
   * messages it sends for them); messages come through `receive`.
   */
  protected abstract subscribeWire(filters: readonly MqttWireFilter[], id: number): Promise<void>;
  /** Unsubscribes from filters. */
  protected abstract unsubscribeWire(filters: readonly MqttWireFilter[]): Promise<void>;
  /** Closes the native connection after subscriber drain. Abort requests immediate cleanup. */
  protected abstract disconnect(signal?: AbortSignal): Promise<void>;

  /**
   * The publisher side of a topic template, made on its first publish or by `declare`. The template
   * (`devices/{deviceId}/commands`) or the target of a topic's policy is reported, never the filled
   * topic, which may name a device; a publish without either is reported once per connection as
   * `DIRECT_TOPIC`.
   */
  private _writerOf(target: string, reported: MessagingTarget | undefined): MqttWriter {
    let writer = this._mqttWriters.get(target);
    if (writer === undefined) {
      writer = {
        marker: messagingHookTool.observer(mqttHooks, this._writerEndpoint(target, reported)),
        reported,
        isDeclared: false,
      };
      this._mqttWriters.set(target, writer);
    }
    return writer;
  }

  /** The endpoints of the living subscribers, paused ones too, and of the declared writers. */
  private _mqttEndpoints(): MessagingEndpointInput[] {
    if (this._mqttIsClosed) {
      return [];
    }
    const writers = [...this._mqttWriters]
      .filter(([, writer]) => writer.isDeclared)
      .map(([target, writer]) => this._writerEndpoint(target, writer.reported));
    return [...[...this._running, ...this._paused].flatMap((r) => r.endpoints), ...writers];
  }

  /** The endpoint of the publisher side of a target; `reported` is `undefined` for `(direct)`. */
  private _writerEndpoint(
    target: string,
    reported: MessagingTarget | undefined,
  ): MessagingEndpointInput {
    const policy: MessagingPolicy | undefined =
      reported === undefined ? undefined : messagingPolicyTool.policyOf(reported);
    return {
      area: 'mqtt',
      tech: this.tech,
      source: this.name,
      role: 'writer',
      target,
      ...(reported === undefined ? {} : { isPattern: target.includes('{') }),
      ...(policy === undefined ? {} : { policy }),
      own: this._mqttHooks,
    };
  }

  /** The prefix of the topics on the wire, with its `/`; empty without one. */
  private _wirePrefix(): string {
    const { prefix } = this.resolved();
    return prefix === undefined ? '' : `${prefix}/`;
  }

  private _checkOptions(options: O): void {
    this._checkHandlerTimeout(options.handlerTimeoutMs);
    for (const [option, [least, most]] of Object.entries(LIMITED_OPTIONS)) {
      const value: unknown = options[option as keyof typeof LIMITED_OPTIONS];
      if (
        value !== undefined &&
        (typeof value !== 'number' || !Number.isSafeInteger(value) || value < least || value > most)
      ) {
        throw new DeveloperError(
          'leyyo.mqtt.invalid-options',
          `${option} of MQTT ${this.name} is an integer from ${String(least)} to ${String(most)}`,
          {
            connection: this.name,
            driver: this.tech,
            option,
            value,
            hint: 'handlerGraceMs and callTimeoutMs are whole milliseconds, maxPending a count; the limits keep a call or a backlog from growing without end.',
            fix: `Give ${option} as a whole number from ${String(least)} to ${String(most)}, e.g. configure({ ..., callTimeoutMs: 120000, maxPending: 1000 }), or leave it out for the default.`,
          },
        );
      }
    }
    const { prefix } = options;
    if (prefix !== undefined && !NAME.test(prefix)) {
      throw new DeveloperError(
        'leyyo.mqtt.invalid-prefix',
        `The topic prefix "${prefix}" of MQTT ${this.name} must be kebab-case`,
        {
          connection: this.name,
          driver: this.tech,
          prefix,
          hint: 'The prefix becomes the first topic level of every topic and filter; kebab-case keeps it one segment without + or #.',
          fix: "Set a kebab-case prefix: configure({ ..., prefix: 'prod' }) or MQTT_JS_PREFIX=prod, or leave it out.",
        },
      );
    }
  }

  /**
   * Checks a `handlerTimeoutMs`: a whole number of milliseconds from 1 to an hour.
   * @throws {DeveloperError} `leyyo.mqtt.invalid-handler-timeout`.
   */
  private _checkHandlerTimeout(value: unknown): void {
    if (
      value !== undefined &&
      (typeof value !== 'number' ||
        !Number.isSafeInteger(value) ||
        value < 1 ||
        value > MAX_HANDLER_TIMEOUT_MS)
    ) {
      throw new DeveloperError(
        'leyyo.mqtt.invalid-handler-timeout',
        `handlerTimeoutMs of MQTT ${this.name} is an integer from 1 to ${String(MAX_HANDLER_TIMEOUT_MS)}`,
        {
          connection: this.name,
          driver: this.tech,
          value,
          hint: 'A handler holds the acknowledgement of its message, and MQTT.js reads the next packet only after it; the limit keeps a hung handler from stalling the connection.',
          fix: 'Give handlerTimeoutMs as whole milliseconds from 1 to 3600000, e.g. configure({ ..., handlerTimeoutMs: 30000 }) (MQTT_JS_HANDLER_TIMEOUT_MS=30000) or subscribe({ ..., handlerTimeoutMs: 30000 }); leave it out for 60000.',
        },
      );
    }
  }

  /**
   * The subscription identifier of a subscriber, from its wire filters (with the prefix and the
   * `$share` part, sorted): their FNV-1a hash in the range MQTT 5 allows, 1 to 268 435 455. The
   * same filters get the same id in every process, so the ids of the messages a persistent session
   * queued before a deploy still name their subscribers. A collision with another subscriber of the
   * connection takes the next free id; that one is not stable, and `receive` falls back to the
   * filters for a message whose id names no subscriber that matches it.
   */
  private _subscriptionIdOf(wire: readonly MqttWireFilter[]): number {
    const taken = new Set([...this._running, ...this._paused].map((r) => r.id));
    const text = wire
      .map((w) => w.filter)
      .sort()
      .join('\n');
    let hash = FNV_OFFSET;
    for (const byte of Buffer.from(text, 'utf8')) {
      hash = Math.imul(hash ^ byte, FNV_PRIME) >>> 0;
    }
    let id = (hash % MAX_SUBSCRIPTION_ID) + 1;
    while (taken.has(id)) {
      id = (id % MAX_SUBSCRIPTION_ID) + 1;
    }
    return id;
  }

  private _wire<D>(input: MqttPublishInput<D>, type: string): MqttWireOutgoing {
    const own = input.headers ?? {};
    const mode = this._cloudEventsMode();
    for (const name of Object.keys(own)) {
      const lower = name.toLowerCase();
      if (
        RESERVED_HEADERS.includes(lower) ||
        (mode === 'binary' && CE_ATTRIBUTES.includes(lower))
      ) {
        throw new DeveloperError(
          'leyyo.mqtt.reserved-header',
          `MQTT ${this.name} writes the header ${name} itself`,
          {
            connection: this.name,
            driver: this.tech,
            header: name,
            hint: 'correlation-id, data-version, content-type and deadline are written by the connection, so an own value would be lost or clash.',
            fix: 'Remove the header from headers; set the version with { dataVersion }, the format with { format } and the deadline with { deadline }.',
          },
        );
      }
    }
    if (!this.hasProperties && Object.keys(own).length > 0) {
      throw new DeveloperError(
        'leyyo.mqtt.no-properties',
        `MQTT ${this.name} has no user properties (MQTT 5) for headers`,
        {
          connection: this.name,
          driver: this.tech,
          headers: Object.keys(own),
          hint: 'Headers travel as MQTT 5 user properties; MQTT 3.1.1 has no place for them.',
          fix: 'Leave headers out, or connect with MQTT 5: protocolVersion: 5 (MQTT_JS_PROTOCOL_VERSION=5, the default).',
        },
      );
    }
    if (!this.hasProperties && input.deadline !== undefined) {
      throw new DeveloperError(
        'leyyo.mqtt.no-properties',
        `MQTT ${this.name} has no user properties (MQTT 5) for the deadline of a message`,
        {
          connection: this.name,
          driver: this.tech,
          headers: [callDeadline.messageHeader.toLowerCase()],
          hint: 'The deadline of a message travels as an MQTT 5 user property; MQTT 3.1.1 has no place for it, so no subscriber would learn of it.',
          fix: 'Leave deadline out, or connect with MQTT 5: protocolVersion: 5 (MQTT_JS_PROTOCOL_VERSION=5, the default).',
        },
      );
    }
    const { dataVersion = 1 } = input;
    if (!Number.isSafeInteger(dataVersion) || dataVersion < 1) {
      throw new DeveloperError(
        'leyyo.mqtt.invalid-data-version',
        `The data version ${String(dataVersion)} on MQTT ${this.name} must be a positive integer`,
        {
          connection: this.name,
          driver: this.tech,
          dataVersion,
          hint: 'Subscribers pick the shape of a payload by its data version; it starts at 1 and grows with each breaking change.',
          fix: 'Pass a whole number from 1: publish(topic, { data, dataVersion: 2 }), or leave it out for 1.',
        },
      );
    }
    const format = input.format ?? 'json';
    const headers: Record<string, string> = {};
    let expirySeconds: number | undefined;
    if (this.hasProperties) {
      Object.assign(headers, own, { 'data-version': String(dataVersion) });
      correlation.toEvent(headers);
      if (input.deadline !== undefined) {
        // The time given for this message, never the deadline of the call that publishes it
        // (server-441); in lower case, as every user property the connection writes.
        const written: Record<string, string> = {};
        callDeadline.toMessage(written, input.deadline);
        for (const [name, value] of Object.entries(written)) {
          headers[name.toLowerCase()] = value;
        }
        // The server's own expiry too: it drops a message it still holds past the deadline
        // (for a session that is away, a retained one), which no subscriber would handle.
        const leftMs = new Date(input.deadline).getTime() - Date.now();
        expirySeconds = Math.min(MAX_EXPIRY_SECONDS, Math.max(1, Math.ceil(leftMs / 1000)));
      }
      // The context fields marked `propagate`, in the W3C `baggage` property, after own entries.
      propagation.toHeaders(headers);
    }
    const base = {
      qos: input.qos ?? 1,
      retain: input.retain ?? false,
      ...(expirySeconds === undefined ? {} : { expirySeconds }),
    };
    if (mode === 'off') {
      return {
        ...base,
        payload: this._payload(input.data, format),
        contentType: CONTENT_TYPES[format],
        headers,
      };
    }
    const attributes: Record<string, string> = {
      specversion: '1.0',
      id: randomUUID(),
      source: `/${systemInfo.serviceName ?? 'service'}`,
      type: input.type ?? type,
      time: new Date().toISOString(),
      datacontenttype: CONTENT_TYPES[format],
      dataversion: String(dataVersion),
    };
    if (mode === 'binary') {
      if (!this.hasProperties) {
        throw new DeveloperError(
          'leyyo.mqtt.no-properties',
          `MQTT ${this.name} has no user properties (MQTT 5) for binary CloudEvents`,
          {
            connection: this.name,
            driver: this.tech,
            hint: 'Binary CloudEvents carry their attributes as MQTT 5 user properties; MQTT 3.1.1 has only the structured mode.',
            fix: "Write structured events on MQTT 3.1.1 (cloudEvents: 'structured', MQTT_CLOUD_EVENTS=structured), or connect with MQTT 5.",
          },
        );
      }
      Object.assign(headers, attributes);
      delete headers['datacontenttype'];
      return {
        ...base,
        payload: this._payload(input.data, format),
        contentType: CONTENT_TYPES[format],
        headers,
      };
    }
    const data =
      format === 'binary'
        ? { data_base64: this._payload(input.data, format).toString('base64') }
        : { data: format === 'text' ? String(input.data) : input.data };
    return {
      ...base,
      payload: Buffer.from(JSON.stringify({ ...attributes, ...data })),
      contentType: STRUCTURED_TYPE,
      headers,
    };
  }

  /** The CloudEvents mode: `MQTT_CLOUD_EVENTS`, the connection's own, else `off`. */
  private _cloudEventsMode(): CloudEventsMode {
    return this._areaSettings()?.cloudEvents ?? this.resolved().cloudEvents ?? 'off';
  }

  /**
   * The data, the version and the headers of a received message: Leyyo's own, a binary CloudEvent
   * (its `dataversion` when `data-version` is missing), or a structured one, whose attributes are
   * added to the headers.
   * @throws {SyntaxError} for a payload that is not what its format says.
   */
  private _decode(
    wire: MqttWireIncoming,
    format: MqttFormat,
  ): { data: unknown; version: string | undefined; headers: Readonly<Record<string, string>> } {
    const isStructured =
      wire.contentType === undefined
        ? !this.hasProperties && this._cloudEventsMode() === 'structured'
        : wire.contentType.toLowerCase().startsWith(STRUCTURED_TYPE);
    if (!isStructured) {
      return {
        data: this._read(wire.payload, format),
        version: wire.headers['data-version'] ?? wire.headers['dataversion'],
        headers: wire.headers,
      };
    }
    const event: unknown = JSON.parse(Buffer.from(wire.payload).toString('utf8'));
    const fields =
      typeof event === 'object' && event !== null ? (event as Record<string, unknown>) : {};
    const headers: Record<string, string> = { ...wire.headers };
    for (const [name, value] of Object.entries(fields)) {
      if (name !== 'data' && name !== 'data_base64' && typeof value === 'string') {
        headers[name] = value;
      }
    }
    const encoded = fields['data_base64'];
    const version = fields['dataversion'];
    return {
      data:
        typeof encoded === 'string'
          ? this._read(Buffer.from(encoded, 'base64'), format)
          : fields['data'],
      version: wire.headers['data-version'] ?? (typeof version === 'string' ? version : undefined),
      headers,
    };
  }

  private _payload(data: unknown, format: MqttFormat): Buffer {
    switch (format) {
      case 'json':
        return Buffer.from(JSON.stringify(data));
      case 'text':
        if (typeof data === 'string') {
          return Buffer.from(data);
        }
        break;
      case 'binary':
        if (data instanceof Uint8Array) {
          return Buffer.from(data.buffer, data.byteOffset, data.byteLength);
        }
        break;
    }
    throw new DeveloperError(
      'leyyo.mqtt.invalid-data',
      `The ${format} data published on MQTT ${this.name} is a ${typeof data}`,
      {
        connection: this.name,
        driver: this.tech,
        format,
        type: typeof data,
        hint: 'The format says how the payload is written: text takes a string, binary a Uint8Array (Buffer), json any value.',
        fix: "Pass data of the format's type, or change the format: { format: 'json' } writes any value.",
      },
    );
  }

  /** The data of a payload; `binary` data is a Node.js buffer over the same bytes, as before. */
  private _read(wire: Uint8Array, format: MqttFormat): unknown {
    const payload = Buffer.isBuffer(wire)
      ? wire
      : Buffer.from(wire.buffer, wire.byteOffset, wire.byteLength);
    switch (format) {
      case 'json':
        return JSON.parse(payload.toString('utf8')) as unknown;
      case 'text':
        return payload.toString('utf8');
      case 'binary':
        return payload;
    }
  }

  /**
   * Runs the handler in an `mqtt` context, within its time limit; a failure (or a handler that took
   * too long) is logged and the message dropped. A `data-version` that is not a positive integer
   * drops the message before the handler, and so does a deadline that passed (`_expire`). A stop or a close of its subscriber aborts the handler's
   * signal (`stopping`); a failure after that is the stop's, not the handler's: counted `dropped`,
   * not logged as an error. Answers whether the message is abandoned: its handler failed after a
   * close aborted it, so it is never acknowledged and the server sends it again.
   */
  private async _handle(
    running: Running,
    topic: string,
    filter: string,
    wire: MqttWireIncoming,
  ): Promise<boolean> {
    if (wire.payload.length === 0) {
      // An empty payload clears a retained message; it carries no data for the handler.
      log.debug('an empty MQTT message (a retained message cleared) was skipped', {
        driver: this.tech,
        filter,
      });
      return false;
    }
    let decoded: ReturnType<MqttBase['_decode']>;
    try {
      decoded = this._decode(wire, running.format);
    } catch (e) {
      log.error('an MQTT payload could not be read', e, {
        driver: this.tech,
        filter,
        format: running.format,
      });
      mqttMetrics.received(this.name, filter, 'invalid');
      return false;
    }
    const version = decoded.version;
    const dataVersion = version === undefined ? 1 : Number(version);
    if (
      version !== undefined &&
      (!DATA_VERSION.test(version) || !Number.isSafeInteger(dataVersion))
    ) {
      // A device may send anything; the value is cut, it may be long.
      log.warn('an MQTT message with an invalid data-version is dropped', {
        mqtt: this.name,
        driver: this.tech,
        filter,
        dataVersion: version.slice(0, 32),
      });
      mqttMetrics.received(this.name, filter, 'invalid');
      return false;
    }
    const message: MqttMessage = {
      topic,
      filter,
      data: decoded.data,
      dataVersion,
      headers: decoded.headers,
      qos: wire.qos,
      isRetained: wire.isRetained,
      isDuplicate: wire.isDuplicate,
    };
    const startedAt = performance.now();
    let result: MqttReceiveResult = 'ok';
    const correlationId = correlation.fromEvent(wire.headers);
    const options = this.resolved();
    const isBaggageTrusted = options.isBaggageTrusted;
    const timeoutMs =
      running.handlerTimeoutMs ?? options.handlerTimeoutMs ?? DEFAULT_HANDLER_TIMEOUT_MS;
    const graceMs = options.handlerGraceMs ?? timeLimits.graceOf(timeoutMs);
    const { group } = running;
    // The message's context and a span under the trace it carries: `process` for the handler,
    // `settle` for the line of its failure, so it carries the trace too (broker-347).
    const inMessage = (name: string, work: () => Promise<void>): Promise<void> =>
      asl.run(
        'event',
        () => {
          messaging.setAll({
            system: 'mqtt',
            destination: filter,
            ...(group === undefined ? {} : { group }),
          });
          callHandler.set('source', filter);
          mqttCall.setAll({
            topic,
            qos: wire.qos,
            isRetained: wire.isRetained,
            isDuplicate: wire.isDuplicate,
          });
          // The publisher's trace context always; the fields it propagated (W3C baggage),
          // through their rules, only when the publishers are trusted: devices could set any
          // field. The connection's own setting wins, else the core decides for the `mqtt` kind
          // of the handler's context (the fork below), never for `event`.
          propagation.fromInbound(wire.headers, {
            trusted: isBaggageTrusted ?? asl.fork('mqtt', () => propagation.isTrusted()),
          });
          // The deadline of the message, when it has one, is the deadline of the call.
          callDeadline.fromMessage(wire.headers);
          // The handler runs in a context of kind `mqtt`, with the fields above: a message comes
          // from outside the service (a device), so the core treats it as a caller and its writes
          // follow the field rules. The fields of `messaging` and `mqttCall` belong to `event`
          // contexts, so they are set in the `event` context around it.
          // The span of the message continues the trace it carries (`traceparent`, an MQTT 5
          // user property; an MQTT 3.1.1 message has none and starts a trace of its own): the
          // handler's span is its child, and the lines written after the handler (its failure,
          // `complete()` of its call-scoped instances) carry the trace (broker-329).
          return this._traced(name, work);
        },
        correlationId === undefined ? {} : { correlationId },
      );
    if (await this._expire(filter, wire, inMessage)) {
      return false;
    }
    const controller = new AbortController();
    // What the handler's calls follow (`callSignal`): the time limit, never a stop, so a deploy
    // does not cut a payment in flight. It belongs to this message alone.
    const cut = new AbortController();
    const { stopping } = running;
    const onStop = (): void => {
      controller.abort(stopping.signal.reason);
    };
    if (stopping.signal.aborted) {
      onStop();
    } else {
      stopping.signal.addEventListener('abort', onStop, { once: true });
    }
    const turn: Turn = { running };
    running.turn = turn;
    try {
      const handled = this._turns.run(turn, () =>
        inMessage(`process ${filter}`, () =>
          asl.fork('mqtt', () => {
            callSignal.set(cut.signal);
            return running.handler(message, controller.signal);
          }),
        ),
      );
      await this._timed(handled, timeoutMs, graceMs, [controller, cut], filter);
    } catch (e) {
      if (stopping.signal.aborted) {
        // Its subscriber stopped or the connection closes and aborted it.
        mqttMetrics.received(this.name, filter, 'dropped');
        return this._isClosing;
      }
      result = 'failed';
      await inMessage(`settle ${filter}`, () => {
        log.error('an MQTT message could not be handled', e, { driver: this.tech, filter });
        return Promise.resolve();
      });
    } finally {
      stopping.signal.removeEventListener('abort', onStop);
      if (running.turn === turn) {
        running.turn = undefined;
      }
    }
    mqttMetrics.received(this.name, filter, result, (performance.now() - startedAt) / 1000);
    return false;
  }

  /**
   * Gives up a message received after its deadline (the `deadline` user property `publish` wrote
   * from `deadline`) without running its handler: a warning in the message's context and the
   * result `expired`; the message is acknowledged as every message a subscriber gives up on.
   * Answers `false` for a message without a deadline, with one that cannot be read, or in time.
   * The header is read in a context of its own, so the context of whoever delivers the message (a
   * publish of the memory server) gets no deadline from it.
   */
  private async _expire(
    filter: string,
    wire: MqttWireIncoming,
    inMessage: (name: string, work: () => Promise<void>) => Promise<void>,
  ): Promise<boolean> {
    const deadline = headerAliases.find(wire.headers, callDeadline.messageHeader);
    if (deadline === undefined) {
      return false;
    }
    const leftMs = asl.run('event', () => callDeadline.fromMessage(wire.headers));
    if (leftMs !== 0) {
      return false;
    }
    await inMessage(`settle ${filter}`, () => {
      // A device may send anything; the value is cut, it may be long.
      log.warn('an MQTT message past its deadline is not handled', {
        mqtt: this.name,
        driver: this.tech,
        filter,
        deadline: deadline.slice(0, 32),
      });
      return Promise.resolve();
    });
    mqttMetrics.received(this.name, filter, 'expired');
    return true;
  }

  /**
   * Runs `work` in a span of the running context, the child of the trace read from the message's
   * headers; ended with the error `work` failed with. Without a tracer it only runs `work`.
   */
  private async _traced<T>(name: string, work: () => Promise<T>): Promise<T> {
    const span = tracing.start(name);
    if (span === undefined) {
      return work();
    }
    try {
      const result = await span.within(work);
      tracing.end(span);
      return result;
    } catch (e) {
      tracing.end(span, BaseError.cast(e));
      throw e;
    }
  }

  /**
   * Waits for a handler, at most `ms`: then its signals abort, the subscriber waits up to `graceMs`
   * more for it to end, and the wait fails with `HandlerTimeoutError`, so the message is settled. A
   * handler still running after the grace is logged and goes on until it ends.
   */
  private async _timed(
    work: Promise<void>,
    ms: number,
    graceMs: number,
    controllers: readonly AbortController[],
    filter: string,
  ): Promise<void> {
    const ended = work.then(
      () => false,
      () => false,
    );
    if (!(await this._within(ended, ms))) {
      await work;
      return;
    }
    const error = new HandlerTimeoutError({ timeoutMs: ms });
    for (const controller of controllers) {
      controller.abort(error);
    }
    if (graceMs > 0 && (await this._within(ended, graceMs))) {
      log.error(
        'a timed-out MQTT handler did not end within its grace; the subscriber takes the next message while it runs',
        error,
        { mqtt: this.name, driver: this.tech, filter, timeoutMs: ms, graceMs },
      );
    }
    throw error;
  }

  /** Waits for `ended` (which never rejects), at most `ms`; answers whether the time ran out first. */
  private async _within(ended: Promise<boolean>, ms: number): Promise<boolean> {
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      return await Promise.race([
        ended,
        new Promise<boolean>((resolve) => {
          timer = setTimeout(() => {
            resolve(true);
          }, ms);
        }),
      ]);
    } finally {
      clearTimeout(timer);
    }
  }

  /**
   * Runs a call of the connection: an optional connection known to be down fails at once (not the
   * ping, which tells whether it is back), the call ends within `callTimeoutMs` (`bounded`, with
   * `onLate` for what it makes later), and the result of the call tells its state (`connections`
   * of `@leyyo/core`). An error of the library becomes the class of `errorClassOf`; only
   * `MqttUnavailableError` marks the connection down. Any failure of the ping is
   * `MqttUnavailableError`: the ping tells whether the server answers.
   */
  private async _run<T>(
    op: string,
    call: (signal: AbortSignal) => Promise<T>,
    onLate?: (value: T) => Promise<void> | void,
  ): Promise<T> {
    const connection = connections.find('mqtt', this.name);
    if (op !== 'ping') {
      connection?.assertUp();
    }
    try {
      // A connection left for its first use opens here; concurrent first calls share one open.
      if (connection !== undefined && !this.isConnected) {
        await connection.ensureOpen();
      }
      if (!this.isConnected) {
        throw new MqttUnavailableError({ connection: this.name, driver: this.tech, op });
      }
      const result = await this.bounded(op, call, onLate);
      connection?.report();
      return result;
    } catch (e) {
      const mapped = this.mapError(e, op);
      const error =
        op === 'ping' && !(mapped instanceof MqttUnavailableError)
          ? MqttUnavailableError.from(mapped, { connection: this.name, driver: this.tech, op })
          : mapped;
      connection?.report(error);
      throw error;
    }
  }
}
