import Type, { type Static } from "typebox";
import { TrellisError } from "./TrellisError.ts";

export const TransportErrorDataSchema = Type.Object({
  id: Type.String(),
  type: Type.Literal("TransportError"),
  message: Type.String(),
  code: Type.String(),
  hint: Type.String(),
  context: Type.Optional(Type.Record(Type.String(), Type.Unknown())),
  traceId: Type.Optional(Type.String()),
});

export type TransportErrorData = Static<typeof TransportErrorDataSchema>;

/** A service may itself have been a client. Report its deadline from the caller's perspective. */
export function remoteTransportTimeout(data: {
  type: string;
  context?: Record<string, unknown>;
}) {
  if (
    data.type !== "TransportError" ||
    !("code" in data) ||
    (data.code !== "trellis.request.timeout" &&
      data.code !== "trellis.transport.timeout")
  ) {
    return undefined;
  }
  return {
    message: "The service reported a timeout while handling the request.",
    hint: "Check the outcome before retrying. The request may still complete.",
    context: { ...data.context, timeoutSource: "server" },
  };
}

/**
 * Error for Trellis runtime transport failures.
 */
export class TransportError extends TrellisError<TransportErrorData> {
  override readonly name = "TransportError" as const;
  readonly code: string;
  readonly hint: string;

  constructor(
    options: ErrorOptions & {
      code: string;
      message: string;
      hint: string;
      context?: Record<string, unknown>;
      id?: string;
      traceId?: string;
    },
  ) {
    const { code, message, hint, ...baseOptions } = options;
    super(message, baseOptions);
    this.code = code;
    this.hint = hint;
  }

  override toSerializable(): TransportErrorData {
    return {
      ...this.baseSerializable(),
      type: this.name,
      code: this.code,
      hint: this.hint,
    };
  }
}
