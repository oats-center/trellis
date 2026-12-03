<script lang="ts">
  import { getTrellis } from "$lib/trellis";
  import { getConsoleAuthority } from "$lib/console/authority.svelte.ts";
  import { canPerform } from "$lib/console/operations.ts";
  import LoadingState from "$lib/components/LoadingState.svelte";
  import NotAllowed from "$lib/components/NotAllowed.svelte";
  import { formatDate } from "$lib/format";

  type AuditEntry = {
    auditId: string;
    actorPrincipalId?: string;
    kind: string;
    targetId: string;
    data: unknown;
    createdAt: string;
  };

  const trellis = getTrellis();
  const authority = getConsoleAuthority();
  const canRead = $derived(canPerform(authority.authority, "auditQuery"));

  let search = $state("");
  let kind = $state("");
  let entries = $state<AuditEntry[]>([]);
  let nextCursor = $state<string | undefined>(undefined);
  let loading = $state(false);
  let error = $state<string | null>(null);
  let expanded = $state<Record<string, boolean>>({});
  let requestSeq = 0;

  async function load(cursor?: string): Promise<void> {
    if (!canRead) return;
    const seq = ++requestSeq;
    loading = true;
    error = null;
    try {
      const result = await trellis.auditQuery({
        page: { limit: 50, ...(cursor ? { cursor } : {}) },
        ...(kind.trim() ? { kind: kind.trim() } : {}),
        ...(search.trim() ? { search: search.trim() } : {}),
      });
      if (seq !== requestSeq) return;
      result.match({
        ok: (value) => {
          const items = value.items as AuditEntry[];
          entries = cursor ? [...entries, ...items] : items;
          nextCursor = value.page.nextCursor;
        },
        err: (err) => {
          error = err.message;
        },
      });
    } finally {
      if (seq === requestSeq) loading = false;
    }
  }

  $effect(() => {
    if (authority.state === "ready" && canRead) {
      void load();
    }
  });
</script>

<div class="mb-4">
  <h1 class="text-2xl font-semibold tracking-tight">Security audit</h1>
  <p class="mt-1 text-sm text-base-content/70">
    Recorded security and administration actions.
  </p>
</div>

{#if authority.state === "ready" && !canRead}
  <NotAllowed what="see the security audit log" />
{:else}
  <div class="mb-4 flex flex-wrap items-center gap-2">
    <input
      type="search"
      class="input input-sm input-bordered w-64"
      placeholder="Search kind, target, actor, or details"
      bind:value={search}
      onkeydown={(e) => e.key === "Enter" && void load()}
    />
    <input
      type="text"
      class="input input-sm input-bordered w-52"
      placeholder="Exact event kind"
      bind:value={kind}
      onkeydown={(e) => e.key === "Enter" && void load()}
    />
    <button
      type="button"
      class="btn btn-sm btn-primary"
      disabled={loading}
      onclick={() => void load()}
    >
      Apply
    </button>
  </div>

  {#if error}
    <div class="alert alert-error mb-4 text-sm">{error}</div>
  {/if}

  {#if loading && entries.length === 0}
    <LoadingState label="Loading security audit..." />
  {:else if entries.length === 0}
    <div
      class="rounded-box border border-base-300 p-8 text-center text-sm text-base-content/70"
    >
      No security audit entries match the current filters.
    </div>
  {:else}
    <div class="overflow-x-auto rounded-box border border-base-300 bg-base-100">
      <table class="table table-sm">
        <thead>
          <tr>
            <th>Time</th>
            <th class="trellis-primary">Event</th>
            <th class="hidden sm:table-cell">Actor</th>
            <th class="hidden md:table-cell">Target</th>
            <th>Details</th>
          </tr>
        </thead>
        <tbody>
          {#each entries as entry (entry.auditId)}
            <tr>
              <td class="whitespace-nowrap text-xs text-base-content/70">
                {formatDate(entry.createdAt)}
              </td>
              <td class="trellis-primary font-mono text-xs">{entry.kind}</td>
              <td class="hidden sm:table-cell font-mono text-xs">
                {entry.actorPrincipalId ?? "system"}
              </td>
              <td class="hidden md:table-cell font-mono text-xs">
                {entry.targetId}
              </td>
              <td>
                <button
                  type="button"
                  class="btn btn-ghost btn-xs"
                  onclick={() =>
                    (expanded = {
                      ...expanded,
                      [entry.auditId]: !expanded[entry.auditId],
                    })}
                >
                  {expanded[entry.auditId] ? "Hide" : "Details"}
                </button>
              </td>
            </tr>
            {#if expanded[entry.auditId]}
              <tr class="bg-base-200/40">
                <td colspan="5">
                  <pre class="overflow-x-auto text-xs">{JSON.stringify(
                      entry.data,
                      null,
                      2,
                    )}</pre>
                </td>
              </tr>
            {/if}
          {/each}
        </tbody>
      </table>
    </div>
    {#if nextCursor}
      <div class="mt-3 flex justify-center">
        <button
          type="button"
          class="btn btn-sm btn-ghost"
          disabled={loading}
          onclick={() => void load(nextCursor)}
        >
          Load more
        </button>
      </div>
    {/if}
  {/if}
{/if}
