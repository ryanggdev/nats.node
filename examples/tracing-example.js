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

// ============================================================
// OpenTelemetry SDK must be initialized BEFORE importing nats.
// ============================================================
const {
  NodeTracerProvider,
} = require("@opentelemetry/sdk-trace-node");
const {
  SimpleSpanProcessor,
  ConsoleSpanExporter,
} = require("@opentelemetry/sdk-trace-base");
const {
  OTLPTraceExporter,
} = require("@opentelemetry/exporter-trace-otlp-http");
const {
  W3CTraceContextPropagator,
} = require("@opentelemetry/core");
const { propagation } = require("@opentelemetry/api");

// Register the W3C TraceContext propagator globally so traceparent/tracestate
// headers are used for context propagation across NATS messages.
propagation.setGlobalPropagator(new W3CTraceContextPropagator());

// When OTEL_EXPORTER_OTLP_ENDPOINT is set (e.g. in Docker Compose pointing to
// Jaeger), export spans there. Otherwise fall back to console output.
// Note: in OTel SDK v2, span processors are passed to the constructor.
let spanProcessor;
if (process.env.OTEL_EXPORTER_OTLP_ENDPOINT) {
  spanProcessor = new SimpleSpanProcessor(new OTLPTraceExporter());
  console.log(
    `[otel] Exporting traces to ${process.env.OTEL_EXPORTER_OTLP_ENDPOINT}`,
  );
} else {
  spanProcessor = new SimpleSpanProcessor(new ConsoleSpanExporter());
  console.log("[otel] Exporting traces to console");
}

const provider = new NodeTracerProvider({ spanProcessors: [spanProcessor] });
provider.register();

// ============================================================
// NATS client with tracing
// ============================================================
const { connect, withTracing, StringCodec } = require("../");

const sc = StringCodec();

// NATS_URL can be overridden via environment (used in Docker Compose).
const NATS_URL = process.env.NATS_URL || "127.0.0.1:4222";

async function main() {
  console.log(`[nats] Connecting to ${NATS_URL}...`);
  const nc = await connect({ servers: NATS_URL });
  console.log(`[nats] Connected to ${nc.getServer()}`);

  // Wrap the connection — all publish/subscribe/request calls are now traced.
  const tnc = withTracing(nc);

  // ---- Subscriber: async iterator style ----
  // Each received message runs inside a CONSUMER span whose parent is the
  // PRODUCER span created when the message was published.
  const sub = tnc.subscribe("greet.*");
  const subDone = (async () => {
    for await (const msg of sub) {
      console.log(`[sub] ${msg.subject}: ${sc.decode(msg.data)}`);
    }
  })();

  // ---- Publisher (PRODUCER span) ----
  tnc.publish("greet.world", sc.encode("hello"));
  tnc.publish("greet.nats", sc.encode("world"));

  // ---- Request/reply: CLIENT span covers full round-trip ----
  // Responder uses callback style (CONSUMER span per message).
  const echoSub = tnc.subscribe("echo", {
    callback: (_err, msg) => {
      if (msg.reply) msg.respond(msg.data);
    },
  });

  try {
    const reply = await tnc.request("echo", sc.encode("ping"), {
      timeout: 3000,
    });
    console.log(`[req] reply: ${sc.decode(reply.data)}`);
  } catch (err) {
    console.error("[req] error:", err.message);
  }

  await nc.flush();

  sub.unsubscribe();
  echoSub.unsubscribe();

  // Wait for the subscriber loop to finish before closing.
  await subDone;

  await nc.close();
  console.log("[nats] Connection closed");
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
