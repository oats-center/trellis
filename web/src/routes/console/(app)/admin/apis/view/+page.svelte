<script lang="ts">
  import { apis } from "$lib/trellis-apis";
  import { page } from "$app/state";
  import { onDestroy, untrack } from "svelte";
  import { getTrellis } from "$lib/trellis";
  import { consoleUrl } from "$lib/console_paths";
  import { RequestScope } from "$lib/console/request_scope.ts";
  import { projectConsoleError } from "$lib/console/display_value.ts";
  import { formatDate } from "$lib/format";
  import ApiActionTree from "$lib/components/ApiActionTree.svelte";
  import CopyButton from "$lib/components/CopyButton.svelte";
  import EmptyState from "$lib/components/EmptyState.svelte";
  import Icon from "$lib/components/Icon.svelte";
  import LoadingState from "$lib/components/LoadingState.svelte";
  import Notice from "$lib/components/Notice.svelte";
  import PageToolbar from "$lib/components/PageToolbar.svelte";
  import SchemaView from "$lib/components/SchemaView.svelte";

  type Detail = apis.auth.ApisGetOutput;
  type Action = Detail["actions"][number];
  type Kind = Action["kind"];

  const KINDS: { kind: Kind; title: string; plural: string }[] = [
    { kind: "rpc", title: "Request", plural: "Requests" },
    { kind: "operation", title: "Operation", plural: "Operations" },
    { kind: "event", title: "Event", plural: "Events" },
    { kind: "live", title: "Live feed", plural: "Live feeds" },
  ];
  const DIRECTIONS: Record<string, string> = {
    call: "Call",
    invoke: "Start",
    observe: "Follow",
    cancel: "Cancel",
    control: "Signal",
    publish: "Publish",
    subscribe: "Receive",
  };

  const trellis = getTrellis();
  const scope = new RequestScope("api-view");
  const apiId = $derived(page.url.searchParams.get("apiId") ?? "");
  let detail = $state.raw<Detail | null>(null);
  let loading = $state(true);
  let error = $state<string | null>(null);
  let tab = $state<"actions" | "permissions" | "idl">("actions");
  let kind = $state<Kind | "all">("all");
  let search = $state("");
  let selectedKey = $state<string | null>(null);

  const keyOf = (action: Action) => `${action.kind}:${action.name}`;
  const kindTitle = (value: string) =>
    KINDS.find((item) => item.kind === value)?.title ?? value;

  const shown = $derived(
    (detail?.actions ?? []).filter(
      (action) =>
        (kind === "all" || action.kind === kind) &&
        `${action.name} ${action.description ?? ""}`
          .toLowerCase()
          .includes(search.trim().toLowerCase()),
    ),
  );
  const selected = $derived(
    shown.find((action) => keyOf(action) === selectedKey) ?? shown[0] ?? null,
  );
  const capabilities = $derived(
    (detail?.api.capabilities ?? []).filter(
      (item) => item.kind === "capability",
    ),
  );
  const groups = $derived(
    (detail?.api.capabilities ?? []).filter((item) => item.kind === "group"),
  );

  /** The permissions that let someone use an action, by what they let them do. */
  function allowedBy(
    action: Action,
  ): { direction: string; titles: string[] }[] {
    const byDirection = new Map<string, string[]>();
    for (const capability of capabilities)
      for (const allow of capability.allows)
        if (allow.name === action.name && allow.kind === action.kind)
          byDirection.set(allow.direction, [
            ...(byDirection.get(allow.direction) ?? []),
            capability.title,
          ]);
    return [...byDirection].map(([direction, titles]) => ({
      direction: DIRECTIONS[direction] ?? direction,
      titles,
    }));
  }

  function select(name: string, actionKind: Kind): void {
    tab = "actions";
    kind = "all";
    search = "";
    selectedKey = `${actionKind}:${name}`;
  }

  async function load(id: string): Promise<void> {
    const token = scope.begin();
    loading = true;
    error = null;
    detail = null;
    try {
      const response = await trellis.apisGet({ apiId: id }).orThrow();
      if (scope.isCurrent(token)) detail = response;
    } catch (cause) {
      if (scope.isCurrent(token)) error = projectConsoleError(cause).message;
    } finally {
      if (scope.settle(token)) loading = false;
    }
  }

  $effect(() => {
    const id = apiId;
    untrack(() => {
      selectedKey = page.url.searchParams.get("action");
      void load(id);
    });
  });
  // Errors that carry the same details read once, with every name above them.
  function errorGroups(errors: { name: string; payload?: unknown }[]) {
    const groups = new Map<
      string,
      { key: string; names: string[]; payload: unknown }
    >();
    for (const failure of errors) {
      const key = JSON.stringify(failure.payload ?? null);
      const group = groups.get(key) ?? {
        key,
        names: [],
        payload: failure.payload,
      };
      group.names.push(failure.name);
      groups.set(key, group);
    }
    return [...groups.values()];
  }
  onDestroy(() => scope.dispose());
</script>

{#snippet schemaSection(title: string, schema: unknown)}
  {#if schema !== undefined}
    <SchemaView {title} {schema} />
  {/if}
{/snippet}

<section class="space-y-5">
  <a
    class="inline-flex items-center gap-1 text-sm text-base-content/65 hover:text-base-content"
    href={consoleUrl("/admin/apis")}
    ><Icon name="chevronDown" size={14} class="rotate-90" />All APIs</a
  >
  {#if loading}
    <LoadingState label="Loading API" />
  {:else if error}
    <Notice variant="error">{error}</Notice>
  {:else if detail}
    {@const api = detail.api}
    {@const totalActions = detail.actions.length}
    {@const rpcCount = detail.actions.filter((a) => a.kind === "rpc").length}
    {@const opCount = detail.actions.filter(
      (a) => a.kind === "operation",
    ).length}
    {@const eventCount = detail.actions.filter(
      (a) => a.kind === "event",
    ).length}
    {@const liveCount = detail.actions.filter((a) => a.kind === "live").length}
    <PageToolbar title={api.title} description={api.description}>
      {#snippet meta()}
        {#if api.version}<span class="badge badge-neutral">{api.version}</span
          >{/if}
      {/snippet}
    </PageToolbar>

    <div class="grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
      <div class="trellis-section p-4">
        <p class="trellis-eyebrow">Total actions</p>
        <p class="mt-1 text-2xl font-semibold tabular-nums">{totalActions}</p>
        <p class="mt-1 flex items-center gap-1 text-xs text-base-content/60">
          <code class="truncate">{api.apiId}</code>
          <CopyButton value={api.apiId} label="Copy API ID" />
        </p>
      </div>
      <div class="trellis-section p-4">
        <p class="trellis-eyebrow">Requests</p>
        <p class="mt-1 text-2xl font-semibold tabular-nums">{rpcCount}</p>
        <p class="mt-1 text-xs text-base-content/60">
          {opCount}
          {opCount === 1 ? "operation" : "operations"}
        </p>
      </div>
      <div class="trellis-section p-4">
        <p class="trellis-eyebrow">Events & live feeds</p>
        <p class="mt-1 text-2xl font-semibold tabular-nums">
          {eventCount + liveCount}
        </p>
        <p class="mt-1 text-xs text-base-content/60">
          {eventCount}
          {eventCount === 1 ? "event" : "events"} · {liveCount} live
        </p>
      </div>
      <div class="trellis-section p-4">
        <p class="trellis-eyebrow">Permissions</p>
        <p class="mt-1 text-2xl font-semibold tabular-nums">
          {capabilities.length}
        </p>
        <p class="mt-1 text-xs text-base-content/60">
          Installed {formatDate(api.acceptedAt)}
        </p>
      </div>
    </div>

    {#if totalActions > 0}
      <div class="trellis-section space-y-2 p-4">
        <div class="flex flex-wrap items-center justify-between gap-2 text-xs">
          <span class="font-medium text-base-content/75">Action mix</span>
          <div
            class="flex flex-wrap items-center gap-x-4 gap-y-1 text-base-content/65"
          >
            {#if rpcCount > 0}
              <span class="inline-flex items-center gap-1.5">
                <span class="h-2 w-2 rounded-full bg-primary"></span>
                Requests ({rpcCount})
              </span>
            {/if}
            {#if eventCount > 0}
              <span class="inline-flex items-center gap-1.5">
                <span class="h-2 w-2 rounded-full bg-info"></span>
                Events ({eventCount})
              </span>
            {/if}
            {#if opCount > 0}
              <span class="inline-flex items-center gap-1.5">
                <span class="h-2 w-2 rounded-full bg-warning"></span>
                Operations ({opCount})
              </span>
            {/if}
            {#if liveCount > 0}
              <span class="inline-flex items-center gap-1.5">
                <span class="h-2 w-2 rounded-full bg-success"></span>
                Live feeds ({liveCount})
              </span>
            {/if}
          </div>
        </div>
        <div
          class="flex h-2 w-full overflow-hidden rounded-full bg-base-200"
          role="img"
          aria-label={`Action breakdown: ${rpcCount} requests, ${eventCount} events, ${opCount} operations, ${liveCount} live feeds`}
        >
          {#if rpcCount > 0}
            <div
              class="h-full bg-primary"
              style={`width: ${(rpcCount / totalActions) * 100}%`}
            ></div>
          {/if}
          {#if eventCount > 0}
            <div
              class="h-full bg-info"
              style={`width: ${(eventCount / totalActions) * 100}%`}
            ></div>
          {/if}
          {#if opCount > 0}
            <div
              class="h-full bg-warning"
              style={`width: ${(opCount / totalActions) * 100}%`}
            ></div>
          {/if}
          {#if liveCount > 0}
            <div
              class="h-full bg-success"
              style={`width: ${(liveCount / totalActions) * 100}%`}
            ></div>
          {/if}
        </div>
      </div>
    {/if}

    <div class="trellis-segment" role="tablist" aria-label="Show">
      {#each [["actions", "Actions"], ["permissions", "Permissions"], ["idl", "IDL"]] as const as [value, label] (value)}
        <button
          type="button"
          role="tab"
          aria-selected={tab === value}
          class={tab === value ? "active" : ""}
          onclick={() => (tab = value)}>{label}</button
        >
      {/each}
    </div>

    {#if tab === "actions"}
      <div class="api-explorer">
        <div class="trellis-section min-w-0 p-3">
          <input
            class="input input-sm w-full"
            type="search"
            placeholder="Find an action"
            aria-label="Find an action"
            bind:value={search}
          />
          <div class="mt-2 flex flex-wrap gap-1">
            {#each [{ kind: "all", plural: "All" }, ...KINDS] as item (item.kind)}
              {#if item.kind === "all" || detail.actions.some((action) => action.kind === item.kind)}
                <button
                  type="button"
                  class={["trellis-chip", kind === item.kind && "active"]}
                  aria-pressed={kind === item.kind}
                  onclick={() => (kind = item.kind as Kind | "all")}
                  >{item.plural}</button
                >
              {/if}
            {/each}
          </div>
          <div class="mt-3 max-h-[38rem] overflow-y-auto pr-1">
            <ApiActionTree
              actions={shown}
              selectedKey={selected ? keyOf(selected) : null}
              forceExpanded={search.trim().length > 0}
              onselect={(action) => (selectedKey = keyOf(action))}
            />
          </div>
        </div>

        <div class="trellis-section min-w-0 space-y-5 p-5">
          {#if selected}
            <header class="space-y-1">
              <p class="text-xs text-base-content/60">
                {kindTitle(selected.kind)}
              </p>
              <h2
                class="flex flex-wrap items-center gap-2 text-lg font-semibold"
              >
                <code>{selected.name}</code>
                {#if selected.paginated}<span class="badge badge-sm">Paged</span
                  >{/if}
                {#if selected.upload}<span class="badge badge-sm"
                    >Accepts an upload</span
                  >{/if}
                {#if selected.stream}<span class="badge badge-sm"
                    >Streams the upload</span
                  >{/if}
                {#if selected.download}<span class="badge badge-sm"
                    >Can return a download</span
                  >{/if}
              </h2>
              {#if selected.description}<p
                  class="whitespace-pre-line text-base-content/75"
                >
                  {selected.description}
                </p>{:else}<p class="text-sm text-base-content/55">
                  No description.
                </p>{/if}
            </header>

            <section class="space-y-1">
              <h3 class="text-sm font-semibold">Who can use it</h3>
              {#each allowedBy(selected) as entry (entry.direction)}
                <p class="text-sm">
                  <span class="text-base-content/60">{entry.direction}:</span>
                  {entry.titles.join(", ")}
                </p>
              {:else}
                <p class="text-sm text-base-content/60">
                  No permission lists it.
                </p>
              {/each}
            </section>

            {@render schemaSection(
              selected.kind === "live" ? "Request" : "Input",
              selected.input,
            )}
            {@render schemaSection(
              selected.kind === "operation" ? "Result" : "Output",
              selected.output,
            )}
            {@render schemaSection("Progress", selected.progress)}
            {@render schemaSection("Live updates", selected.update)}
            {@render schemaSection(
              selected.kind === "live" ? "Each item" : "Data",
              selected.payload,
            )}
            {#if selected.params.length}
              <section class="space-y-1">
                <h3 class="text-sm font-semibold">Routed by</h3>
                <p class="text-sm">
                  {#each selected.params as param, index (param)}{index
                      ? ", "
                      : ""}<code>{param}</code>{/each}
                </p>
              </section>
            {/if}
            {#each Object.entries(selected.signals) as [name, schema] (name)}
              {@render schemaSection(`Signal ${name}`, schema)}
            {/each}
            {#if selected.errors.length}
              <section class="errors-card">
                <header class="errors-header"><h3>Errors</h3></header>
                {#each errorGroups(selected.errors) as group (group.key)}
                  <div class="errors-row">
                    <div class="flex flex-wrap gap-1.5">
                      {#each group.names as name (name)}<code
                          class="errors-name">{name}</code
                        >{/each}
                    </div>
                    {#if group.payload !== undefined}
                      <div class="mt-2">
                        <SchemaView schema={group.payload} />
                      </div>
                    {/if}
                  </div>
                {/each}
              </section>
            {/if}
          {:else}
            <EmptyState title="Choose an action" />
          {/if}
        </div>
      </div>
    {:else if tab === "permissions"}
      <div class="trellis-section divide-y divide-base-300">
        {#each [...groups, ...capabilities] as capability (capability.identity.capabilityId)}
          <article class="space-y-1 p-5">
            <h2 class="flex flex-wrap items-center gap-2 font-semibold">
              {capability.title}
              {#if capability.kind === "group"}<span class="badge badge-sm"
                  >Group of {capability.members.length}</span
                >{/if}
            </h2>
            <p class="text-sm text-base-content/70">{capability.description}</p>
            <p class="text-xs text-base-content/55">
              <code>{capability.identity.capabilityId}</code>
            </p>
            {#if capability.kind === "group"}
              <p class="pt-1 text-sm">
                <span class="text-base-content/60">Includes</span>
                {capabilities
                  .filter((member) =>
                    capability.members.includes(member.identity.capabilityId),
                  )
                  .map((member) => member.title)
                  .join(", ")}
              </p>
            {:else if capability.allows.length}
              <p class="pt-1 text-sm">
                <span class="text-base-content/60">Allows</span>
                {#each capability.allows as allow, index (`${allow.kind}:${allow.name}:${allow.direction}`)}{index
                    ? ", "
                    : " "}<button
                    type="button"
                    class="link link-hover"
                    onclick={() => select(allow.name, allow.kind)}
                    ><code>{allow.name}</code></button
                  >{/each}
              </p>
            {/if}
          </article>
        {:else}
          <EmptyState class="m-4" title="This API offers no permissions" />
        {/each}
      </div>
    {:else}
      <div class="trellis-section p-4">
        <div class="mb-2 flex justify-end">
          <CopyButton value={detail.canonicalIdl} label="Copy IDL" />
        </div>
        <pre
          class="max-h-[40rem] overflow-auto rounded-field bg-base-200/50 p-4 text-xs leading-relaxed">{detail.canonicalIdl}</pre>
      </div>
    {/if}
  {/if}
</section>

<style>
  .errors-card {
    background: var(--color-base-100);
    border: 1px solid var(--color-base-300);
    border-radius: 0.75rem;
    font-size: 0.875rem;
    overflow: hidden;
  }
  .errors-header {
    background: color-mix(in oklab, var(--color-base-200) 70%, transparent);
    border-bottom: 1px solid var(--color-base-300);
    padding: 0.55rem 0.9rem;
  }
  .errors-header h3 {
    font-size: 0.8125rem;
    font-weight: 600;
    letter-spacing: 0.02em;
    text-transform: uppercase;
  }
  .errors-row {
    padding: 0.65rem 0.9rem;
  }
  .errors-row + .errors-row {
    border-top: 1px solid var(--color-base-300);
  }
  .errors-name {
    background: color-mix(in oklab, var(--color-error) 10%, transparent);
    border-radius: 0.375rem;
    color: var(--color-error);
    font-weight: 600;
    padding: 0.05rem 0.4rem;
  }
  .api-explorer {
    align-items: start;
    display: grid;
    gap: 1rem;
    grid-template-columns: minmax(0, 1fr);
  }
  @media (min-width: 64rem) {
    .api-explorer {
      grid-template-columns: minmax(17rem, 23rem) minmax(0, 1fr);
    }
  }
</style>
