<script lang="ts">
  import { onDestroy, untrack } from "svelte";
  import type { apis } from "$lib/trellis-apis";
  import { getTrellis } from "$lib/trellis";
  import {
    authorityIdentityChanged,
    getConsoleAuthority,
  } from "$lib/console/authority.svelte.ts";
  import { canPerform } from "$lib/console/operations.ts";
  import { projectConsoleError } from "$lib/console/display_value.ts";
  import { classifyMutationError } from "$lib/console/mutation.ts";
  import { tablePage, traverseAll } from "$lib/console/paging.ts";
  import { RequestScope } from "$lib/console/request_scope.ts";
  import {
    nextCursorPage,
    previousCursorPage,
    resetCursorHistory,
    type CursorHistory,
  } from "$lib/cursor_history.ts";
  import ConfirmationModal from "$lib/components/ConfirmationModal.svelte";
  import CopyButton from "$lib/components/CopyButton.svelte";
  import DataTable from "$lib/components/DataTable.svelte";
  import EmptyState from "$lib/components/EmptyState.svelte";
  import Icon from "$lib/components/Icon.svelte";
  import LoadingState from "$lib/components/LoadingState.svelte";
  import Notice from "$lib/components/Notice.svelte";
  import PageToolbar from "$lib/components/PageToolbar.svelte";
  import Pager from "$lib/components/Pager.svelte";
  import ResourceInspector from "$lib/components/ResourceInspector.svelte";
  import StatusBadge from "$lib/components/StatusBadge.svelte";
  import {
    classifyScope,
    inferWorkspaceLabel,
    matchesScopeFilter,
    type ScopeFilter,
  } from "$lib/console/scope.ts";
  import { consoleUrl, resolve } from "$lib/console_paths";
  import { humanizeName } from "$lib/format";
  import { newId } from "@oatscenter/trellis";

  type Resource = apis.auth.ResourcesListOutput["items"][number];
  const trellis = getTrellis();
  const authority = getConsoleAuthority();
  const scope = new RequestScope("resources");
  let open = $state<string | null>(null);
  const KINDS: Record<string, string> = {
    kv: "Key-value store",
    store: "File store",
    state: "Saved state",
    job: "Job queue",
    eventConsumer: "Event subscription",
    webhook: "Webhook",
  };
  const KIND_COLORS: Record<string, string> = {
    kv: "bg-primary",
    store: "bg-info",
    state: "bg-success",
    job: "bg-warning",
    eventConsumer: "bg-secondary",
    webhook: "bg-accent",
  };
  // Owner names make "used by" readable; IDs are the fallback.
  let ownerNames = $state.raw<Map<string, string>>(new Map());
  let scopeFilter = $state<ScopeFilter>("domain");
  let groupBy = $state<"owner" | "type">("owner");
  let search = $state("");
  let inspecting = $state.raw<Resource | null>(null);

  async function loadOwners(): Promise<void> {
    const listed = await traverseAll(async (page) => {
      const response = await trellis.deploymentsList({ page }).orThrow();
      return { items: response.items, cursor: response.page.nextCursor };
    });
    ownerNames = new Map(
      listed.items.map((item) => [item.deploymentId, humanizeName(item.title)]),
    );
  }
  let resources = $state.raw<Resource[]>([]);
  /** Every unused allocation, so each one can be decided on in one place. */
  let unused = $state.raw<readonly Resource[]>([]);
  let unusedComplete = $state(true);
  let history = $state(resetCursorHistory());
  let nextCursor = $state<string>();
  let loading = $state(true);
  let readError = $state<string | null>(null);
  let actionMessage = $state<string | null>(null);
  let busy = $state(false);
  let uncertain = $state(false);
  let confirmation: ConfirmationModal | undefined = $state();
  const authorityState = $derived(authority.state);
  const authorityDigest = $derived(authority.authority?.authorityDigest);
  const canRead = $derived(canPerform(authority.authority, "resourcesList"));
  const canRemove = $derived(
    canPerform(authority.authority, "resourcesRemove"),
  );
  const canInspectData = $derived(
    canPerform(authority.authority, "resourcesListEntries"),
  );
  const isInspectable = (resource: Resource): boolean =>
    resource.state === "ready" &&
    (resource.kind === "kv" ||
      resource.kind === "store" ||
      resource.kind === "state");

  function ownerDisplay(resource: Resource): string {
    return (
      ownerNames.get(resource.ownerId) ??
      humanizeName(
        resource.participantId ?? resource.clientId ?? resource.ownerId,
      )
    );
  }

  function resourceScope(resource: Resource) {
    return classifyScope(
      ownerNames.get(resource.ownerId),
      resource.participantId,
      resource.clientId,
      resource.localName,
    );
  }

  function deepLinkFor(
    resource: Resource,
  ): { label: string; href: string } | null {
    if (resource.kind === "job") {
      return { label: "View jobs", href: consoleUrl("/admin/jobs") };
    }
    if (resource.kind === "eventConsumer") {
      return { label: "View events", href: consoleUrl("/admin/events") };
    }
    if (resource.kind === "webhook" && resource.ownerKind !== "user") {
      return {
        label: "Webhooks",
        href: `${resolve("/admin/services/[deploymentId]", { deploymentId: resource.ownerId })}?tab=webhooks`,
      };
    }
    if (resource.ownerKind !== "user" && ownerNames.has(resource.ownerId)) {
      return {
        label: "Service",
        href: resolve("/admin/services/[deploymentId]", {
          deploymentId: resource.ownerId,
        }),
      };
    }
    return null;
  }

  const workspaceLabel = $derived(
    inferWorkspaceLabel(
      resources.map((r) => ownerNames.get(r.ownerId) ?? r.participantId),
      "Workspace",
    ),
  );

  const filteredResources = $derived.by(() => {
    const q = search.trim().toLowerCase();
    return resources.filter((resource) => {
      if (!matchesScopeFilter(resourceScope(resource), scopeFilter))
        return false;
      if (!q) return true;
      return `${resource.localName} ${ownerDisplay(resource)} ${KINDS[resource.kind] ?? resource.kind} ${resource.resourceId}`
        .toLowerCase()
        .includes(q);
    });
  });

  const kindBreakdown = $derived.by(() => {
    const counts = new Map<string, number>();
    for (const r of filteredResources) {
      counts.set(r.kind, (counts.get(r.kind) ?? 0) + 1);
    }
    return [...counts.entries()]
      .map(([kind, count]) => ({
        kind,
        label: KINDS[kind] ?? humanizeName(kind),
        color: KIND_COLORS[kind] ?? "bg-base-content/40",
        count,
      }))
      .sort((a, b) => b.count - a.count);
  });

  const groupedResources = $derived.by(() => {
    const map = new Map<
      string,
      {
        key: string;
        title: string;
        subtitle: string;
        scope: "domain" | "system" | null;
        items: Resource[];
      }
    >();
    for (const r of filteredResources) {
      if (groupBy === "owner") {
        const key = `${r.ownerKind}:${r.ownerId}`;
        const existing = map.get(key) ?? {
          key,
          title: ownerDisplay(r),
          subtitle: r.ownerKind === "user" ? "Person" : "Service",
          scope: resourceScope(r),
          items: [],
        };
        existing.items.push(r);
        map.set(key, existing);
      } else {
        const key = r.kind;
        const existing = map.get(key) ?? {
          key,
          title: KINDS[r.kind] ?? humanizeName(r.kind),
          subtitle: `${r.kind} resources`,
          scope: null,
          items: [],
        };
        existing.items.push(r);
        map.set(key, existing);
      }
    }
    return [...map.values()].sort(
      (a, b) =>
        b.items.length - a.items.length || a.title.localeCompare(b.title),
    );
  });

  async function load(pageHistory: CursorHistory = history): Promise<void> {
    if (authorityState !== "ready" || !canRead) return;
    const token = scope.begin();
    loading = true;
    readError = null;
    try {
      const [result, detached] = await Promise.all([
        trellis
          .resourcesList(
            { page: tablePage(pageHistory.cursor) },
            { timeout: 10_000 },
          )
          .orThrow(),
        traverseAll(async (page) => {
          const response = await trellis
            .resourcesList(
              { page, state: "detached" as const },
              { timeout: 10_000 },
            )
            .orThrow();
          return { items: response.items, cursor: response.page.nextCursor };
        }),
      ]);
      if (!scope.isCurrent(token)) return;
      if (!detached.complete && detached.items.length === 0)
        throw detached.error;
      resources = result.items;
      nextCursor = result.page.nextCursor;
      history = pageHistory;
      unused = detached.items;
      unusedComplete = detached.complete;
    } catch (cause) {
      if (scope.isCurrent(token))
        readError = projectConsoleError(cause).message;
    } finally {
      if (scope.settle(token)) loading = false;
    }
  }

  async function remove(resource: Resource): Promise<void> {
    if (
      busy ||
      uncertain ||
      loading ||
      readError ||
      resource.state !== "detached" ||
      !canRemove
    )
      return;
    const intent = Object.freeze({
      input: Object.freeze({
        resourceId: resource.resourceId,
        expectedRevision: resource.revision,
        idempotencyKey: newId("idempotencyKey"),
      }) satisfies apis.auth.ResourcesRemoveInput,
      name: resource.localName,
      owner: `${resource.ownerKind} ${resource.ownerId}`,
      route: scope.key,
      identity: authority.identity,
    });
    busy = true;
    actionMessage = null;
    try {
      const confirmed = await confirmation?.confirm({
        title: "Permanently delete this storage?",
        message:
          "Its data is deleted and can't be recovered. If you keep it, the service can use it again when it comes back.",
        confirmLabel: "Permanently delete",
        targetLabel: "Storage",
        targetName: `${intent.name} · ${intent.owner}`,
        expectedValue: intent.name,
        details: `Resource ID: ${intent.input.resourceId} · Revision: ${intent.input.expectedRevision}`,
      });
      if (
        !confirmed ||
        scope.disposed ||
        scope.key !== intent.route ||
        authorityIdentityChanged(intent.identity, authority.identity) ||
        !canPerform(authority.authority, "resourcesRemove")
      )
        return;
      await trellis
        .resourcesRemove(intent.input, { timeout: 10_000 })
        .orThrow();
      if (scope.disposed) return;
      actionMessage = `Deletion requested for ${intent.name}. Refresh to inspect its current state.`;
      await load();
    } catch (cause) {
      if (scope.disposed) return;
      const outcome = classifyMutationError(cause);
      uncertain = outcome.kind === "unknown";
      // A refusal says what changed, such as storage put back to use or
      // already being deleted; the list reloads to show it. Nothing is sent
      // again.
      actionMessage = uncertain
        ? "Deletion outcome unknown. No retry was sent. Refresh to inspect the allocation; deletion controls remain disabled for this page visit."
        : projectConsoleError(cause).message;
      await load();
    } finally {
      if (!scope.disposed) busy = false;
    }
  }

  $effect(() => {
    const ready = authorityState === "ready" && authorityDigest !== undefined;
    const permitted = canRead;
    untrack(() => {
      scope.invalidate();
      if (!ready) {
        loading = authorityState === "checking";
        return;
      }
      if (!permitted) {
        resources = [];
        nextCursor = undefined;
        loading = false;
        readError = "You do not have permission to read resources.";
        return;
      }
      void load();
      void loadOwners().catch(() => {});
    });
  });
  onDestroy(() => scope.dispose());
</script>

{#snippet nameCell(resource: Resource)}
  <button
    type="button"
    class="text-left"
    aria-expanded={open === resource.resourceId}
    onclick={() =>
      (open = open === resource.resourceId ? null : resource.resourceId)}
  >
    <span class="block font-medium hover:underline"
      >{humanizeName(resource.localName)}</span
    >
  </button>
  <span class="block text-xs text-base-content/60"
    >{KINDS[resource.kind] ?? humanizeName(resource.kind)} ·
    <span class="trellis-identifier text-[0.7rem]">{resource.resourceId}</span
    ></span
  >
  <span class="block text-xs text-base-content/60 sm:hidden"
    >{resource.state === "detached" ? "Was used by" : "Used by"}
    {ownerNames.get(resource.ownerId) ??
      humanizeName(resource.participantId ?? resource.clientId ?? "—")}</span
  >
{/snippet}

{#snippet ownerCell(resource: Resource)}
  <span class="block"
    >{ownerNames.get(resource.ownerId) ??
      humanizeName(resource.participantId ?? resource.clientId ?? "—")}</span
  >
  <span class="block text-xs text-base-content/60"
    >{resource.ownerKind === "user" ? "Person" : "Service"}</span
  >
{/snippet}

{#snippet details(resource: Resource, columns: number)}
  <tr class="bg-base-200/40">
    <td colspan={columns}>
      <dl class="grid gap-x-6 gap-y-2 text-sm sm:grid-cols-[max-content_1fr]">
        <dt class="text-base-content/60">Type</dt>
        <dd>{KINDS[resource.kind] ?? humanizeName(resource.kind)}</dd>
        <dt class="text-base-content/60">Name in its program</dt>
        <dd><code>{resource.localName}</code></dd>
        <dt class="text-base-content/60">Owner</dt>
        <dd>
          {ownerNames.get(resource.ownerId) ?? resource.ownerId}
          <span class="text-base-content/60"
            >· {resource.ownerKind === "user" ? "Person" : "Service"}</span
          >
        </dd>
        {#if resource.participantId}
          <dt class="text-base-content/60">Program</dt>
          <dd><code>{resource.participantId}</code></dd>
        {/if}
        {#if resource.clientId}
          <dt class="text-base-content/60">App</dt>
          <dd><code>{resource.clientId}</code></dd>
        {/if}
        {#if resource.browserOrigin}
          <dt class="text-base-content/60">Web address</dt>
          <dd>{resource.browserOrigin}</dd>
        {/if}
        <dt class="text-base-content/60">Resource ID</dt>
        <dd class="flex items-center gap-1">
          <code class="trellis-identifier break-all">{resource.resourceId}</code
          >
          <CopyButton value={resource.resourceId} label="Copy resource ID" />
        </dd>
        <dt class="text-base-content/60">Changes</dt>
        <dd>{resource.revision}</dd>
      </dl>
    </td>
  </tr>
{/snippet}

<section class="space-y-5">
  <PageToolbar
    title="Resources"
    description="Storage that services and devices use. Unused storage stays until you delete it."
  >
    {#snippet actions()}
      <button
        class="btn btn-ghost"
        disabled={loading || busy || !canRead}
        onclick={() => void load()}>Refresh</button
      >
    {/snippet}
  </PageToolbar>

  {#if actionMessage}<Notice variant={uncertain ? "warning" : "info"}
      >{actionMessage}</Notice
    >{/if}
  {#if readError}<Notice variant="error"
      >{readError} Deleting is off until the list loads again.</Notice
    >{/if}

  {#if unused.length > 0}
    <section
      class="trellis-section unused-storage"
      aria-labelledby="unused-storage-title"
    >
      <div class="p-4 pb-2">
        <h2 id="unused-storage-title" class="font-semibold">
          Unused storage <span class="badge badge-warning badge-sm"
            >{unused.length}{unusedComplete ? "" : "+"}</span
          >
        </h2>
        <p class="mt-1 text-sm text-base-content/70">
          Nothing uses these any more, usually because the service or device
          that had them was removed or changed. Their data is kept until you
          delete them; a service that comes back can use its storage again.
        </p>
      </div>
      <DataTable>
        <thead>
          <tr>
            <th class="trellis-primary">Name</th>
            <th class="hidden sm:table-cell">Was used by</th>
            <th><span class="sr-only">Actions</span></th>
          </tr>
        </thead>
        <tbody>
          {#each unused as resource (resource.resourceId)}
            <tr>
              <td class="trellis-primary">{@render nameCell(resource)}</td>
              <td class="hidden sm:table-cell">{@render ownerCell(resource)}</td
              >
              <td class="text-right">
                {#if canRemove}<button
                    class="btn btn-outline btn-error btn-sm"
                    aria-label={`Delete ${resource.localName} used by ${resource.ownerKind} ${resource.ownerId}`}
                    disabled={busy ||
                      uncertain ||
                      loading ||
                      readError !== null}
                    onclick={() => void remove(resource)}>Delete</button
                  >{/if}
              </td>
            </tr>
            {#if open === resource.resourceId}
              {@render details(resource, 3)}
            {/if}
          {/each}
        </tbody>
      </DataTable>
    </section>
  {/if}

  {#if inspecting}
    {#key inspecting.resourceId}
      <ResourceInspector
        resource={inspecting}
        ownerLabel={ownerDisplay(inspecting)}
        onclose={() => (inspecting = null)}
      />
    {/key}
  {/if}

  <section class="space-y-4" aria-labelledby="all-storage-title">
    {#if resources.length > 0}
      {@const inUseCount = filteredResources.filter(
        (r) => r.state === "ready",
      ).length}
      <div class="trellis-section space-y-3 p-4">
        <div class="flex flex-wrap items-center justify-between gap-2">
          <div>
            <h2 id="all-storage-title" class="text-sm font-semibold">
              Storage breakdown
            </h2>
            <p class="text-xs text-base-content/60 tabular-nums">
              {filteredResources.length} shown · {inUseCount} in use · {unused.length}
              unused
            </p>
          </div>
          <div class="flex flex-wrap items-center gap-2">
            <div class="trellis-segment" role="group" aria-label="Scope filter">
              {#each [["domain", workspaceLabel], ["all", "All"], ["system", "System"]] as const as [val, label] (val)}
                <button
                  type="button"
                  class={scopeFilter === val ? "active" : ""}
                  aria-pressed={scopeFilter === val}
                  onclick={() => (scopeFilter = val)}>{label}</button
                >
              {/each}
            </div>
            <div class="trellis-segment" role="group" aria-label="Group by">
              <button
                type="button"
                class={groupBy === "owner" ? "active" : ""}
                aria-pressed={groupBy === "owner"}
                onclick={() => (groupBy = "owner")}>By owner</button
              >
              <button
                type="button"
                class={groupBy === "type" ? "active" : ""}
                aria-pressed={groupBy === "type"}
                onclick={() => (groupBy = "type")}>By type</button
              >
            </div>
          </div>
        </div>

        {#if kindBreakdown.length > 0}
          <div
            class="flex h-2.5 w-full overflow-hidden rounded-full bg-base-200"
            role="img"
            aria-label="Resource breakdown by type"
          >
            {#each kindBreakdown as seg (seg.kind)}
              <div
                class={["h-full", seg.color]}
                style={`width: ${(seg.count / Math.max(1, filteredResources.length)) * 100}%`}
                title={`${seg.label}: ${seg.count}`}
              ></div>
            {/each}
          </div>
          <div
            class="flex flex-wrap items-center gap-x-4 gap-y-1 text-xs text-base-content/70"
          >
            {#each kindBreakdown as seg (seg.kind)}
              <span class="inline-flex items-center gap-1.5 tabular-nums">
                <span class={["h-2 w-2 rounded-full", seg.color]}></span>
                {seg.label} ({seg.count})
              </span>
            {/each}
          </div>
        {/if}

        <input
          class="input input-sm w-full max-w-sm"
          type="search"
          placeholder="Filter by resource name, owner, or type"
          aria-label="Filter resources"
          bind:value={search}
        />
      </div>
    {:else}
      <h2 id="all-storage-title" class="sr-only">All storage</h2>
    {/if}

    {#if loading && resources.length === 0}
      <div class="trellis-section">
        <LoadingState label="Loading resources" />
      </div>
    {:else if resources.length === 0 && !readError}
      <div class="trellis-section">
        <EmptyState
          class="m-4"
          title="No storage yet"
          description="Storage appears when services and devices are set up."
        />
      </div>
    {:else if groupedResources.length === 0}
      <div class="trellis-section">
        <EmptyState
          class="m-4"
          title="No matching resources"
          description="Try clearing the filter or switching scope."
        />
      </div>
    {:else}
      <div class="grid gap-4 md:grid-cols-2">
        {#each groupedResources as group (group.key)}
          <div class="trellis-section flex flex-col">
            <div
              class="flex items-center justify-between gap-2 border-b border-base-300 px-4 py-3"
            >
              <div class="min-w-0">
                <h3 class="truncate text-sm font-semibold">{group.title}</h3>
                <p class="text-xs text-base-content/60">{group.subtitle}</p>
              </div>
              <div class="flex shrink-0 items-center gap-1.5">
                {#if group.scope}
                  <span class="badge badge-ghost badge-xs">
                    {group.scope === "system" ? "System" : workspaceLabel}
                  </span>
                {/if}
                <span class="badge badge-neutral badge-xs tabular-nums">
                  {group.items.length}
                </span>
              </div>
            </div>
            <ul class="divide-y divide-base-300/70">
              {#each group.items as resource (resource.resourceId)}
                {@const link = deepLinkFor(resource)}
                <li class="px-4 py-2.5">
                  <div class="flex items-center justify-between gap-2">
                    <button
                      type="button"
                      class="min-w-0 flex-1 text-left"
                      aria-expanded={open === resource.resourceId}
                      onclick={() =>
                        (open =
                          open === resource.resourceId
                            ? null
                            : resource.resourceId)}
                    >
                      <span class="flex items-center gap-1.5">
                        <Icon
                          name="chevronDown"
                          size={12}
                          class={`shrink-0 text-base-content/50 transition-transform ${open === resource.resourceId ? "" : "-rotate-90"}`}
                        />
                        <span
                          class="truncate text-sm font-medium hover:underline"
                        >
                          {humanizeName(resource.localName)}
                        </span>
                      </span>
                      <span class="ml-4 block text-xs text-base-content/60">
                        {#if groupBy === "owner"}
                          {KINDS[resource.kind] ?? humanizeName(resource.kind)}
                        {:else}
                          {ownerDisplay(resource)}
                        {/if}
                      </span>
                    </button>
                    <div class="flex shrink-0 items-center gap-2">
                      {#if canInspectData && isInspectable(resource)}
                        <button
                          type="button"
                          class="btn btn-outline btn-xs text-xs"
                          onclick={() => (inspecting = resource)}
                          >Inspect data</button
                        >
                      {/if}
                      {#if link}
                        <a href={link.href} class="btn btn-ghost btn-xs text-xs"
                          >{link.label}</a
                        >
                      {/if}
                      <StatusBadge
                        compact
                        status={resource.state === "ready"
                          ? "healthy"
                          : resource.state === "failed"
                            ? "unhealthy"
                            : resource.state === "pending" ||
                                resource.state === "destroying" ||
                                resource.state === "detached"
                              ? "degraded"
                              : "offline"}
                        label={resource.state === "detached"
                          ? "Unused"
                          : resource.state === "ready"
                            ? "In use"
                            : resource.state === "destroying"
                              ? "Deleting"
                              : humanizeName(resource.state)}
                      />
                    </div>
                  </div>
                  {#if open === resource.resourceId}
                    <dl
                      class="mt-2.5 ml-4 grid gap-x-4 gap-y-1 rounded-md border border-base-300 bg-base-200/40 p-2.5 text-xs sm:grid-cols-[max-content_1fr]"
                    >
                      <dt class="text-base-content/60">Resource ID</dt>
                      <dd class="flex items-center gap-1">
                        <code class="trellis-identifier break-all"
                          >{resource.resourceId}</code
                        >
                        <CopyButton
                          value={resource.resourceId}
                          label="Copy resource ID"
                        />
                      </dd>
                      <dt class="text-base-content/60">Local name</dt>
                      <dd><code>{resource.localName}</code></dd>
                      {#if resource.participantId}
                        <dt class="text-base-content/60">Program</dt>
                        <dd><code>{resource.participantId}</code></dd>
                      {/if}
                      <dt class="text-base-content/60">Revision</dt>
                      <dd class="tabular-nums">{resource.revision}</dd>
                    </dl>
                  {/if}
                </li>
              {/each}
            </ul>
          </div>
        {/each}
      </div>
    {/if}

    {#if resources.length > 0 || history.back.length > 0 || nextCursor !== undefined}
      <div class="trellis-section">
        <Pager
          summary={`Showing ${resources.length} on this page`}
          canPrevious={history.back.length > 0}
          canNext={nextCursor !== undefined}
          busy={loading || busy}
          onPrevious={() => void load(previousCursorPage(history))}
          onNext={() => {
            if (nextCursor !== undefined)
              void load(nextCursorPage(history, nextCursor));
          }}
        />
      </div>
    {/if}
  </section>
</section>

<ConfirmationModal bind:this={confirmation} />

<style>
  .unused-storage {
    border-color: color-mix(
      in oklab,
      var(--color-warning) 45%,
      var(--color-base-300)
    );
  }
</style>
