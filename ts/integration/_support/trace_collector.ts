import { once } from "node:events";
import { createServer } from "node:http";
import { buffer } from "node:stream/consumers";
import { Root } from "protobufjs";
import schema from "./otlp_trace_schema.json" with { type: "json" };
import type { Attributes } from "./otlp.ts";

const decoder = Root.fromJSON(schema).lookupType(
  "opentelemetry.proto.collector.trace.v1.ExportTraceServiceRequest",
);

interface SpanIds {
  traceId: string;
  spanId: string;
}

interface WireSpan extends SpanIds {
  parentSpanId?: string;
  name: string;
  kind: number;
  status?: { code?: number };
  attributes: Attributes;
  links: SpanIds[];
}

type Export = {
  resourceSpans: {
    resource: { attributes: Attributes };
    scopeSpans: { spans: WireSpan[] }[];
  }[];
};

/** Receives real OTLP/HTTP protobuf exports from the SDK and server processes. */
export class TraceCollector {
  readonly spans: (Omit<WireSpan, "attributes"> & {
    service: string | null | undefined;
    attributes: Record<string, string | undefined>;
  })[] = [];
  readonly #http = createServer(async (request, response) => {
    try {
      const bytes = await buffer(request);
      const payload = decoder.toObject(decoder.decode(bytes), {
        arrays: true,
        bytes: String,
      }) as Export;
      for (const group of payload.resourceSpans) {
        const service = group.resource.attributes.find(
          (attr) => attr.key === "service.name",
        )?.value?.stringValue;
        for (const scope of group.scopeSpans)
          for (const span of scope.spans) {
            const ids = ({ traceId, spanId }: SpanIds) => ({
              traceId: Buffer.from(traceId, "base64").toString("hex"),
              spanId: Buffer.from(spanId, "base64").toString("hex"),
            });
            this.spans.push({
              ...span,
              ...ids(span),
              service,
              parentSpanId: Buffer.from(
                span.parentSpanId ?? "",
                "base64",
              ).toString("hex"),
              links: span.links.map(ids),
              attributes: Object.fromEntries(
                span.attributes.map((a) => [
                  a.key,
                  a.value?.stringValue ?? undefined,
                ]),
              ),
            });
          }
      }
      response
        .writeHead(200, { "Content-Type": "application/x-protobuf" })
        .end();
    } catch (error) {
      this.#error = error;
      response.writeHead(400).end();
    }
  });
  #error?: unknown;
  /** Configure only the child processes under test. */
  async start() {
    this.#http.listen(0, "127.0.0.1");
    await once(this.#http, "listening");
    const address = this.#http.address();
    if (!address || typeof address === "string")
      throw new Error("No collector port");
    return {
      OTEL_EXPORTER_OTLP_TRACES_ENDPOINT: `http://127.0.0.1:${address.port}/v1/traces`,
      OTEL_TRACES_EXPORTER: "otlp",
      OTEL_METRICS_EXPORTER: "none",
      OTEL_TRACES_SAMPLER: "always_on",
      OTEL_BSP_SCHEDULE_DELAY: "100",
    };
  }
  /** Finish receiving exports and surface any wire decoding failure. */
  async stop() {
    await this.#http[Symbol.asyncDispose]();
    if (this.#error) throw this.#error;
  }
}
