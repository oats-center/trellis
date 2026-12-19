import type { AppTrellis } from "$lib/trellis";
import type { apis } from "$lib/trellis-apis";
import { apiLabel } from "./plain_labels.ts";
import { traverseAll } from "./paging.ts";

export type Installation =
  apis.auth.HttpApisListOutput["installations"][number];
export type Declaration = NonNullable<
  apis.auth.HttpApisListOutput["declaration"]
>;

/** Load the complete installation selector only when someone opens a form. */
export async function installedApis(client: AppTrellis) {
  const result = await traverseAll(async ({ cursor }) => {
    const page = await client.httpApisList({ after: cursor }).orThrow();
    return { items: page.installations, cursor: page.next };
  });
  if (!result.complete) throw result.error;
  const byName = Map.groupBy(result.items, (item) => apiLabel(item.apiId));
  return result.items.map((item) => {
    const title = apiLabel(item.apiId);
    const paths = item.mounts.filter((m) => m.enabled);
    const path = paths.length
      ? "/api/" +
        paths[0]!.segment +
        (paths.length > 1 ? " +" + (paths.length - 1) : "")
      : "Unpublished";
    return {
      ...item,
      label:
        paths.length || byName.get(title)!.length === 1
          ? title + " · " + path
          : item.apiId,
      showIdentity: byName.get(title)!.length > 1,
    };
  });
}

/** Resolve the IDL behind a specific revision, including a path pinned before an update. */
export async function describeApi(
  client: AppTrellis,
  { apiId, generation, revision }: Installation,
  at = revision,
) {
  const result = await client
    .httpApisList({ describe: { apiId, generation, revision: at } })
    .orThrow();
  if (!result.declaration)
    throw new Error("The server did not return the HTTP declaration.");
  return result.declaration;
}
