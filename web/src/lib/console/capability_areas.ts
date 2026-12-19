import { apiLabel, sentenceName } from "./plain_labels.ts";

/** Human-readable API and role names, including the area of a legacy grant. */
export function capabilityArea(capabilityId: string): {
  id: string;
  title: string;
  api: string;
} {
  const colon = capabilityId.indexOf(":");
  const prefix = colon < 0 ? "" : capabilityId.slice(0, colon);
  const local = colon < 0 ? capabilityId : capabilityId.slice(colon + 1);
  const area = local.split(".")[0] ?? local;
  // "trellis.auth.v1" → "trellis.auth@v1" for the API's short name.
  const api = apiLabel(prefix.replace(/\.(v\d+)$/, "@$1"));
  return { id: `${prefix}:${area}`, title: sentenceName(area), api };
}
