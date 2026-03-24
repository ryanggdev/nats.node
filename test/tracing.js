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
"use strict";

const test = require("ava");

// ---- OTel SDK setup (must be before nats import) ---
const {
  BasicTracerProvider,
} = require("@opentelemetry/sdk-trace-base");
const {
  InMemorySpanExporter,
  SimpleSpanProcessor,
} = require("@opentelemetry/sdk-trace-base");
const {
  W3CTraceContextPropagator,
} = require("@opentelemetry/core");
const { propagation, SpanKind, SpanStatusCode } = require("@opentelemetry/api");

propagation.setGlobalPropagator(new W3CTraceContextPropagator());

// ---- nats ----
const {
  connect,
  withTracing,
  StringCodec,
} = require("../");
const { NatsServer } = require("./helpers/launcher");

const sc = StringCodec();

// ---- Helper: fresh exporter + provider per test ----
function makeProvider() {
  const exporter = new InMemorySpanExporter();
  const provider = new BasicTracerProvider({
    spanProcessors: [new SimpleSpanProcessor(exporter)],
  });
  provider.register();
  return { exporter, provider };
}

// ---- Tests ----

test("tracing - withTracing returns same connection if already wrapped", async (t) => {
  const ns = await NatsServer.start();
  const nc = await connect({ port: ns.port });
  const tnc = withTracing(nc);
  const tnc2 = withTracing(tnc);
  t.is(tnc, tnc2); // same reference — not double-wrapped
  await nc.close();
  await ns.stop();
});

test("tracing - publish emits a PRODUCER span with messaging attributes", async (t) => {
  const { exporter } = makeProvider();

  const ns = await NatsServer.start();
  const nc = await connect({ port: ns.port });
  const tnc = withTracing(nc);

  // Subscribe without tracing so we don't create consumer spans here
  const sub = nc.subscribe("test.publish");
  tnc.publish("test.publish", sc.encode("hello"));
  await nc.flush();
  sub.unsubscribe();

  const spans = exporter.getFinishedSpans();
  t.is(spans.length, 1);

  const span = spans[0];
  t.is(span.name, "test.publish publish");
  t.is(span.kind, SpanKind.PRODUCER);
  t.is(span.attributes["messaging.system"], "nats");
  t.is(span.attributes["messaging.destination.name"], "test.publish");
  t.is(span.attributes["messaging.operation.name"], "publish");
  t.is(span.status.code, SpanStatusCode.OK);

  await nc.close();
  await ns.stop();
});

test("tracing - subscribe iterator emits a CONSUMER span per message", async (t) => {
  const { exporter } = makeProvider();

  const ns = await NatsServer.start();
  const nc = await connect({ port: ns.port });
  const tnc = withTracing(nc);

  const sub = tnc.subscribe("test.sub");

  // Publish WITHOUT tracing so we get a clean consumer span with no parent
  nc.publish("test.sub", sc.encode("msg1"));
  await nc.flush();

  // Consume one message then close
  for await (const _msg of sub) {
    sub.unsubscribe();
  }

  const spans = exporter.getFinishedSpans();
  t.is(spans.length, 1);

  const span = spans[0];
  t.is(span.name, "test.sub process");
  t.is(span.kind, SpanKind.CONSUMER);
  t.is(span.attributes["messaging.system"], "nats");
  t.is(span.attributes["messaging.destination.name"], "test.sub");
  t.is(span.attributes["messaging.operation.name"], "process");
  t.is(span.status.code, SpanStatusCode.OK);

  await nc.close();
  await ns.stop();
});

test("tracing - subscribe callback emits a CONSUMER span per message", async (t) => {
  const { exporter } = makeProvider();

  const ns = await NatsServer.start();
  const nc = await connect({ port: ns.port });
  const tnc = withTracing(nc);

  await new Promise((resolve) => {
    tnc.subscribe("test.callback", {
      callback: (_err, msg) => {
        resolve(msg);
      },
    });
    nc.publish("test.callback", sc.encode("cb-msg"));
  });

  await nc.flush();

  const spans = exporter.getFinishedSpans();
  t.true(spans.length >= 1);

  const span = spans.find((s) => s.name === "test.callback receive");
  t.truthy(span);
  t.is(span.kind, SpanKind.CONSUMER);
  t.is(span.attributes["messaging.operation.name"], "receive");
  t.is(span.status.code, SpanStatusCode.OK);

  await nc.close();
  await ns.stop();
});

test("tracing - request emits a CLIENT span", async (t) => {
  const { exporter } = makeProvider();

  const ns = await NatsServer.start();
  const nc = await connect({ port: ns.port });
  const tnc = withTracing(nc);

  // Responder without tracing
  const sub = nc.subscribe("test.req", {
    callback: (_err, msg) => {
      if (msg.reply) msg.respond(sc.encode("pong"));
    },
  });

  const reply = await tnc.request("test.req", sc.encode("ping"), {
    timeout: 2000,
  });
  t.is(sc.decode(reply.data), "pong");

  sub.unsubscribe();

  const spans = exporter.getFinishedSpans();
  const span = spans.find((s) => s.name === "test.req request");
  t.truthy(span);
  t.is(span.kind, SpanKind.CLIENT);
  t.is(span.attributes["messaging.system"], "nats");
  t.is(span.attributes["messaging.destination.name"], "test.req");
  t.is(span.status.code, SpanStatusCode.OK);

  await nc.close();
  await ns.stop();
});

test("tracing - request timeout sets ERROR status on span", async (t) => {
  const { exporter } = makeProvider();

  const ns = await NatsServer.start();
  const nc = await connect({ port: ns.port });
  const tnc = withTracing(nc);

  await t.throwsAsync(
    () => tnc.request("test.nobody.listening", sc.encode("ping"), { timeout: 500 }),
  );

  const spans = exporter.getFinishedSpans();
  const span = spans.find((s) => s.name === "test.nobody.listening request");
  t.truthy(span);
  t.is(span.status.code, SpanStatusCode.ERROR);

  await nc.close();
  await ns.stop();
});

test("tracing - publish/subscribe context propagation links spans", async (t) => {
  const { exporter } = makeProvider();

  const ns = await NatsServer.start();
  const nc = await connect({ port: ns.port });
  const tnc = withTracing(nc);

  const sub = tnc.subscribe("test.propagation");
  tnc.publish("test.propagation", sc.encode("hello"));
  await nc.flush();

  for await (const _msg of sub) {
    sub.unsubscribe();
  }

  const spans = exporter.getFinishedSpans();
  const publishSpan = spans.find((s) => s.name === "test.propagation publish");
  const processSpan = spans.find((s) => s.name === "test.propagation process");

  t.truthy(publishSpan);
  t.truthy(processSpan);

  // The consumer span's parent should be the producer span
  t.is(
    processSpan.parentSpanId,
    publishSpan.spanContext().spanId,
  );

  await nc.close();
  await ns.stop();
});
