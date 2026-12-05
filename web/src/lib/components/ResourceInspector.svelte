<script lang="ts">
  import { onDestroy, untrack } from "svelte";
  import type { apis } from "$lib/trellis-apis";
  import { getTrellis } from "$lib/trellis";
  import { RequestScope } from "$lib/console/request_scope.ts";
  import { projectConsoleError } from "$lib/console/display_value.ts";
  import { boundedNumber, formatDate, humanizeName } from "$lib/format";
  import CopyButton from "./CopyButton.svelte";
  import EmptyState from "./EmptyState.svelte";
  import Icon from "./Icon.svelte";
  import LoadingState from "./LoadingState.svelte";
  import Notice from "./Notice.svelte";

  type Resource = apis.auth.ResourcesListOutput["items"][number];
  type EntrySummary = apis.auth.ResourcesListEntriesOutput["items"][number];
  type EntryDetail = apis.auth.ResourcesGetEntryOutput;

  type Props = {
    resource: Resource;
    ownerLabel: string;
    onclose: () => void;
  };

  let { resource, ownerLabel, onclose }: Props = $props();

  const trellis = getTrellis();
  const listScope = new RequestScope("resource-inspector-list");
  const entryScope = new RequestScope("resource-inspector-entry");

  let prefix = $state("");
  let entries = $state.raw<EntrySummary[]>([]);
  let nextCursor = $state<string | undefined>(undefined);
  let totalEstimate = $state<bigint | undefined>(undefined);
  let loadingList = $state(true);
  let listError = $state<string | null>(null);

  let selectedKey = $state<string | null>(null);
  let detail = $state.raw<EntryDetail | null>(null);
  let loadingEntry = $state(false);
  let entryError = $state<string | null>(null);

  function formatBytes(value: bigint): string {
    const n = boundedNumber(value);
    if (n < 1024) return `${n} B`;
    if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB`;
    if (n < 1024 * 1024 * 1024) return `${(n / (1024 * 1024)).toFixed(1)} MB`;
    return `${(n / (1024 * 1024 * 1024)).toFixed(1)} GB`;
  }

  async function loadList(append = false): Promise<void> {
    const token = listScope.begin();
    loadingList = true;
    listError = null;
    try {
      const response = await trellis
        .resourcesListEntries({
          resourceId: resource.resourceId,
          ...(prefix.trim() ? { prefix: prefix.trim() } : {}),
          ...(append && nextCursor ? { cursor: nextCursor } : {}),
          limit: 50,
        })
        .orThrow();
      if (!listScope.isCurrent(token)) return;
      entries = append ? [...entries, ...response.items] : response.items;
      nextCursor = response.nextCursor;
      totalEstimate = response.totalEstimate;
    } catch (cause) {
      if (listScope.isCurrent(token))
        listError = projectConsoleError(cause).message;
    } finally {
      if (listScope.settle(token)) loadingList = false;
    }
  }

  async function inspectEntry(key: string): Promise<void> {
    selectedKey = key;
    const token = entryScope.begin();
    loadingEntry = true;
    entryError = null;
    detail = null;
    try {
      const response = await trellis
        .resourcesGetEntry({
          resourceId: resource.resourceId,
          key,
        })
        .orThrow();
      if (!entryScope.isCurrent(token)) return;
      detail = response;
    } catch (cause) {
      if (entryScope.isCurrent(token))
        entryError = projectConsoleError(cause).message;
    } finally {
      if (entryScope.settle(token)) loadingEntry = false;
    }
  }

  function downloadEntry(entry: EntryDetail): void {
    let bytes: Uint8Array;
    let mime = "application/octet-stream";
    if (entry.base64) {
      const bin = atob(entry.base64);
      bytes = new Uint8Array(bin.length);
      for (let i = 0; i < bin.length; i += 1) bytes[i] = bin.charCodeAt(i);
      if (entry.contentKind === "json") {
        mime = "application/json; charset=utf-8";
      }
    } else if (entry.text !== undefined) {
      bytes = new TextEncoder().encode(entry.text);
      mime =
        entry.contentKind === "json"
          ? "application/json; charset=utf-8"
          : "text/plain; charset=utf-8";
    } else {
      return;
    }
    const copy = new Uint8Array(bytes.byteLength);
    copy.set(bytes);
    const blob = new Blob([copy], { type: mime });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = entry.key.split("/").pop() || "entry";
    a.click();
    URL.revokeObjectURL(url);
  }

  $effect(() => {
    const id = resource.resourceId;
    untrack(() => {
      void id;
      prefix = "";
      selectedKey = null;
      detail = null;
      nextCursor = undefined;
      void loadList(false);
    });
  });

  onDestroy(() => {
    listScope.dispose();
    entryScope.dispose();
  });
</script>

<section
  class="trellis-section space-y-4 p-5"
  aria-label={`Inspect ${resource.localName}`}
>
  <div class="flex flex-wrap items-start justify-between gap-3">
    <div class="min-w-0">
      <p class="trellis-eyebrow">Read-only resource inspector</p>
      <h2 class="text-base font-semibold">
        {humanizeName(resource.localName)}
        <span class="font-normal text-base-content/60">· {ownerLabel}</span>
      </h2>
      <p class="text-xs text-base-content/60">
        {resource.kind.toUpperCase()} ·
        {#if totalEstimate !== undefined}
          <span class="tabular-nums">{totalEstimate} entries</span>
        {:else}
          <span class="tabular-nums">{entries.length} loaded</span>
        {/if}
      </p>
    </div>
    <div class="flex items-center gap-2">
      <button
        type="button"
        class="btn btn-ghost btn-sm"
        disabled={loadingList}
        onclick={() => void loadList(false)}
        ><Icon name="refresh" size={14} />Refresh</button
      >
      <button
        type="button"
        class="btn btn-ghost btn-sm"
        onclick={onclose}
        aria-label="Close inspector"
        ><Icon name="close" size={16} />Close</button
      >
    </div>
  </div>

  <form
    class="flex flex-wrap items-center gap-2"
    onsubmit={(event) => {
      event.preventDefault();
      void loadList(false);
    }}
  >
    <input
      class="input input-sm w-full max-w-sm font-mono"
      type="search"
      placeholder="Filter by key prefix"
      aria-label="Filter by key prefix"
      bind:value={prefix}
    />
    <button type="submit" class="btn btn-outline btn-sm" disabled={loadingList}
      >Filter</button
    >
  </form>

  {#if listError}<Notice variant="error">{listError}</Notice>{/if}

  <div class="grid gap-4 lg:grid-cols-[minmax(14rem,22rem)_minmax(0,1fr)]">
    <div class="rounded-box border border-base-300 bg-base-100">
      {#if loadingList && entries.length === 0}
        <LoadingState label="Listing entries" />
      {:else if entries.length === 0}
        <EmptyState
          class="m-4"
          title="No entries"
          description={prefix.trim()
            ? "No keys match this prefix."
            : "This resource currently has no stored entries."}
        />
      {:else}
        <ul class="max-h-[28rem] divide-y divide-base-300/70 overflow-y-auto">
          {#each entries as item (item.key)}
            <li>
              <button
                type="button"
                class={[
                  "flex w-full items-center justify-between gap-2 px-3 py-2 text-left text-xs transition-colors",
                  selectedKey === item.key
                    ? "bg-primary/12 font-medium text-base-content"
                    : "hover:bg-base-200/70",
                ]}
                onclick={() => void inspectEntry(item.key)}
              >
                <span class="min-w-0 flex-1">
                  <code class="block truncate text-xs">{item.key}</code>
                  <span
                    class="block text-[0.7rem] text-base-content/55 tabular-nums"
                  >
                    {formatBytes(
                      item.sizeBytes,
                    )}{#if item.revision !== undefined}
                      · rev {item.revision}{/if}
                  </span>
                </span>
              </button>
            </li>
          {/each}
        </ul>
        {#if nextCursor}
          <div class="border-t border-base-300 p-2 text-center">
            <button
              type="button"
              class="btn btn-ghost btn-xs"
              disabled={loadingList}
              onclick={() => void loadList(true)}>Load more</button
            >
          </div>
        {/if}
      {/if}
    </div>

    <div class="min-w-0 rounded-box border border-base-300 bg-base-100 p-4">
      {#if !selectedKey}
        <p class="py-10 text-center text-sm text-base-content/60">
          Select a key or object on the left to inspect its metadata and
          read-only preview.
        </p>
      {:else if loadingEntry}
        <LoadingState label="Reading entry" />
      {:else if entryError}
        <Notice variant="error">{entryError}</Notice>
      {:else if detail}
        <div class="space-y-3">
          <div class="flex flex-wrap items-start justify-between gap-2">
            <div class="min-w-0">
              <code class="block break-all text-sm font-semibold"
                >{detail.key}</code
              >
              <p class="mt-0.5 text-xs text-base-content/60 tabular-nums">
                {formatBytes(detail.sizeBytes)} · {detail.contentKind.toUpperCase()}
                {#if detail.revision !== undefined}· rev {detail.revision}{/if}
                {#if detail.updatedAt}· updated {formatDate(
                    detail.updatedAt,
                  )}{/if}
              </p>
            </div>
            <div class="flex shrink-0 items-center gap-1.5">
              {#if detail.text !== undefined}
                <CopyButton value={detail.text} label="Copy value" />
              {/if}
              {#if detail.kind === "store" && !detail.truncated && (detail.base64 || detail.text !== undefined)}
                <button
                  type="button"
                  class="btn btn-outline btn-xs"
                  onclick={() => detail && downloadEntry(detail)}
                  >Download</button
                >
              {/if}
            </div>
          </div>

          {#if detail.truncated}
            <Notice variant="info"
              >Preview truncated at 64 KiB (full entry is {formatBytes(
                detail.sizeBytes,
              )}).</Notice
            >
          {/if}

          {#if detail.contentKind === "empty"}
            <p class="text-sm text-base-content/60">Empty value (0 bytes).</p>
          {:else if detail.contentKind === "binary"}
            <div
              class="rounded-md border border-base-300 bg-base-200/40 p-3 text-xs text-base-content/70"
            >
              Binary payload ({formatBytes(detail.sizeBytes)}). Not displayed as
              text.
            </div>
          {:else if detail.text !== undefined}
            <pre
              class="max-h-[24rem] overflow-auto rounded-md border border-base-300 bg-base-200/40 p-3 font-mono text-xs leading-relaxed">{detail.text}</pre>
          {/if}
        </div>
      {/if}
    </div>
  </div>
</section>
