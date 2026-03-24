/*
 * Copyright 2024 The NATS Authors
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import {
  context,
  propagation,
  SpanKind,
  SpanStatusCode,
  trace,
} from "@opentelemetry/api";
import type { Span, TextMapGetter, TextMapSetter, Tracer } from "@opentelemetry/api";

import type {
  Msg,
  MsgHdrs,
  NatsConnection,
  PublishOptions,
  RequestOptions,
  Subscription,
  SubscriptionOptions,
} from "../nats-base-client/mod";
import { headers } from "../nats-base-client/mod";

// ---------------------------------------------------------------------------
// TextMap adapters: OTel propagation API <-> NATS MsgHdrs
// ---------------------------------------------------------------------------

const natsHeaderSetter: TextMapSetter<MsgHdrs> = {
  set(carrier: MsgHdrs, key: string, value: string): void {
    carrier.set(key, value);
  },
};

const natsHeaderGetter: TextMapGetter<MsgHdrs> = {
  get(carrier: MsgHdrs, key: string): string | undefined {
    const v = carrier.get(key);
    return v === "" ? undefined : v;
  },
  keys(carrier: MsgHdrs): string[] {
    return carrier.keys();
  },
};

// ---------------------------------------------------------------------------
// Public options type
// ---------------------------------------------------------------------------

export interface TracingOptions {
  /**
   * A pre-built tracer. If omitted, the global tracer is used:
   * `trace.getTracer(instrumentationName, instrumentationVersion)`.
   */
  tracer?: Tracer;
  /** Name reported to the OTel SDK. Defaults to `"nats"`. */
  instrumentationName?: string;
  /** Version reported to the OTel SDK. Optional. */
  instrumentationVersion?: string;
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

const TRACING_SYMBOL = Symbol("nats.tracing");

function injectContext(existingHdrs: MsgHdrs | undefined, span: Span): MsgHdrs {
  const hdrs = existingHdrs ?? headers();
  propagation.inject(
    trace.setSpan(context.active(), span),
    hdrs,
    natsHeaderSetter,
  );
  return hdrs;
}

function extractContext(msg: Msg) {
  if (msg.headers) {
    return propagation.extract(context.active(), msg.headers, natsHeaderGetter);
  }
  return context.active();
}

function startMessagingSpan(
  tracer: Tracer,
  subject: string,
  operation: string,
  kind: SpanKind,
  operationType: string,
  parentCtx = context.active(),
): Span {
  return tracer.startSpan(
    `${subject} ${operation}`,
    {
      kind,
      attributes: {
        "messaging.system": "nats",
        "messaging.destination.name": subject,
        "messaging.operation.name": operation,
        "messaging.operation.type": operationType,
      },
    },
    parentCtx,
  );
}

// ---------------------------------------------------------------------------
// Subscription wrapper
// ---------------------------------------------------------------------------

/**
 * Wraps a Subscription so that each received message is processed within its
 * own OTel CONSUMER span with parent context extracted from message headers.
 *
 * - Iterator style: span wraps each loop iteration.
 * - Callback style: handled upstream in tracedSubscribe(); this wrapper only
 *   needs to handle the iterator path.
 */
function wrapSubscription(
  sub: Subscription,
  tracer: Tracer,
  subject: string,
): Subscription {
  return new Proxy(sub, {
    get(target: Subscription, prop: PropertyKey, receiver: unknown) {
      if (prop === Symbol.asyncIterator) {
        return async function* () {
          for await (const msg of target) {
            const parentCtx = extractContext(msg);
            const span = startMessagingSpan(
              tracer,
              subject,
              "process",
              SpanKind.CONSUMER,
              "process",
              parentCtx,
            );
            try {
              yield await context.with(
                trace.setSpan(parentCtx, span),
                () => Promise.resolve(msg),
              );
              span.setStatus({ code: SpanStatusCode.OK });
            } catch (err) {
              span.setStatus({
                code: SpanStatusCode.ERROR,
                message: err instanceof Error ? err.message : String(err),
              });
              span.recordException(err as Error);
              throw err;
            } finally {
              span.end();
            }
          }
        };
      }
      return Reflect.get(target, prop, receiver);
    },
  }) as Subscription;
}

// ---------------------------------------------------------------------------
// NatsConnection wrapper
// ---------------------------------------------------------------------------

function tracedPublish(
  nc: NatsConnection,
  tracer: Tracer,
): (subject: string, payload?: Uint8Array, options?: PublishOptions) => void {
  return (subject, payload, options) => {
    const span = startMessagingSpan(
      tracer,
      subject,
      "publish",
      SpanKind.PRODUCER,
      "publish",
    );
    try {
      const hdrs = injectContext(options?.headers, span);
      nc.publish(subject, payload, { ...options, headers: hdrs });
      span.setStatus({ code: SpanStatusCode.OK });
    } catch (err) {
      span.setStatus({
        code: SpanStatusCode.ERROR,
        message: err instanceof Error ? err.message : String(err),
      });
      span.recordException(err as Error);
      throw err;
    } finally {
      span.end();
    }
  };
}

function tracedSubscribe(
  nc: NatsConnection,
  tracer: Tracer,
): (subject: string, opts?: SubscriptionOptions) => Subscription {
  return (subject, opts) => {
    if (opts?.callback) {
      const originalCallback = opts.callback;
      const wrappedOpts: SubscriptionOptions = {
        ...opts,
        callback: (err, msg) => {
          if (err) {
            originalCallback(err, msg);
            return;
          }
          const parentCtx = extractContext(msg);
          const span = startMessagingSpan(
            tracer,
            subject,
            "receive",
            SpanKind.CONSUMER,
            "receive",
            parentCtx,
          );
          context.with(trace.setSpan(parentCtx, span), () => {
            try {
              originalCallback(err, msg);
              span.setStatus({ code: SpanStatusCode.OK });
            } catch (cbErr) {
              span.setStatus({
                code: SpanStatusCode.ERROR,
                message: cbErr instanceof Error ? cbErr.message : String(cbErr),
              });
              span.recordException(cbErr as Error);
              throw cbErr;
            } finally {
              span.end();
            }
          });
        },
      };
      const inner = nc.subscribe(subject, wrappedOpts);
      return wrapSubscription(inner, tracer, subject);
    }

    const inner = nc.subscribe(subject, opts);
    return wrapSubscription(inner, tracer, subject);
  };
}

function tracedRequest(
  nc: NatsConnection,
  tracer: Tracer,
): (subject: string, payload?: Uint8Array, opts?: RequestOptions) => Promise<Msg> {
  return async (subject, payload, opts) => {
    const span = startMessagingSpan(
      tracer,
      subject,
      "request",
      SpanKind.CLIENT,
      "send",
    );
    try {
      const hdrs = injectContext(opts?.headers, span);
      const response = await context.with(
        trace.setSpan(context.active(), span),
        () => nc.request(subject, payload, { ...opts, headers: hdrs }),
      );
      span.setStatus({ code: SpanStatusCode.OK });
      return response;
    } catch (err) {
      span.setStatus({
        code: SpanStatusCode.ERROR,
        message: err instanceof Error ? err.message : String(err),
      });
      span.recordException(err as Error);
      throw err;
    } finally {
      span.end();
    }
  };
}

// ---------------------------------------------------------------------------
// Public factory
// ---------------------------------------------------------------------------

/**
 * Wraps an existing NatsConnection with OpenTelemetry tracing.
 *
 * Publish, subscribe, and request/reply operations will emit spans and
 * propagate W3C TraceContext via NATS message headers. Requires NATS server
 * v2.2+ for header support.
 *
 * ```ts
 * import { connect, withTracing } from "nats";
 *
 * const nc = await connect({ servers: "localhost:4222" });
 * const tnc = withTracing(nc);
 *
 * tnc.publish("orders.created", data);
 * ```
 *
 * @param nc   A connected NatsConnection.
 * @param opts Optional tracing configuration.
 */
export function withTracing(
  nc: NatsConnection,
  opts: TracingOptions = {},
): NatsConnection {
  if ((nc as unknown as Record<symbol, boolean>)[TRACING_SYMBOL]) {
    return nc; // already wrapped — prevent double instrumentation
  }

  const name = opts.instrumentationName ?? "nats";
  const tracer = opts.tracer ?? trace.getTracer(name, opts.instrumentationVersion);

  // Warn when connected server doesn't support headers (pre-2.2)
  const serverInfo = (nc as unknown as { info?: { headers?: boolean } }).info;
  if (serverInfo && serverInfo.headers === false) {
    console.warn(
      "[nats-otel] Connected NATS server does not support message headers. " +
        "Trace context will not propagate across services. Upgrade to NATS Server v2.2+.",
    );
  }

  return new Proxy(nc, {
    get(target: NatsConnection, prop: PropertyKey, receiver: unknown) {
      switch (prop) {
        case TRACING_SYMBOL:
          return true;
        case "publish":
          return tracedPublish(target, tracer);
        case "subscribe":
          return tracedSubscribe(target, tracer);
        case "request":
          return tracedRequest(target, tracer);
        default:
          return Reflect.get(target, prop, receiver);
      }
    },
  }) as NatsConnection;
}
