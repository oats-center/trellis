<script lang="ts" generics="T extends ActionLike">
  import Icon from "$lib/components/Icon.svelte";
  import {
    ancestorPaths,
    buildActionTree,
    type ActionLike,
    type ApiTreeBranch,
    type ApiTreeLeaf,
  } from "$lib/console/api_tree.ts";

  type Props = {
    actions: readonly T[];
    selectedKey: string | null;
    /** When true (e.g. active search filter), all matching branches stay expanded. */
    forceExpanded?: boolean;
    onselect: (action: T) => void;
  };

  let {
    actions,
    selectedKey,
    forceExpanded = false,
    onselect,
  }: Props = $props();

  const KIND_BADGE: Record<string, { short: string; tone: string }> = {
    rpc: { short: "RPC", tone: "bg-primary/15 text-primary" },
    operation: { short: "Op", tone: "bg-warning/15 text-warning" },
    event: { short: "Event", tone: "bg-info/15 text-info" },
    live: { short: "Live", tone: "bg-success/15 text-success" },
  };

  const tree = $derived(buildActionTree(actions));
  let expanded = $state<Set<string>>(new Set());
  let userTouched = $state(false);

  // Default to expanding top-level branches and the selected action's ancestors.
  $effect(() => {
    const next = new Set(userTouched ? expanded : []);
    if (!userTouched) {
      for (const branch of tree.branches) {
        next.add(branch.path);
        if (branch.branches.length <= 3) {
          for (const sub of branch.branches) next.add(sub.path);
        }
      }
    }
    if (selectedKey) {
      const idx = selectedKey.indexOf(":");
      const actionName = idx >= 0 ? selectedKey.slice(idx + 1) : selectedKey;
      for (const p of ancestorPaths(actionName)) next.add(p);
    }
    expanded = next;
  });

  function isExpanded(path: string): boolean {
    return forceExpanded || expanded.has(path);
  }

  function toggleBranch(path: string): void {
    userTouched = true;
    const next = new Set(expanded);
    if (next.has(path)) next.delete(path);
    else next.add(path);
    expanded = next;
  }

  function expandAll(): void {
    userTouched = true;
    expanded = new Set(tree.allBranchPaths);
  }

  function collapseAll(): void {
    userTouched = true;
    expanded = new Set();
  }
</script>

{#snippet leafRow(leaf: ApiTreeLeaf<T>)}
  {@const active = selectedKey === leaf.key}
  {@const badge = KIND_BADGE[leaf.action.kind] ?? {
    short: leaf.action.kind,
    tone: "bg-base-200 text-base-content/70",
  }}
  <li>
    <button
      type="button"
      class={[
        "group flex w-full items-center justify-between gap-2 rounded-md px-2 py-1.5 text-left text-sm transition-colors",
        active
          ? "bg-primary/12 font-medium text-base-content"
          : "text-base-content/85 hover:bg-base-200/80",
      ]}
      aria-current={active ? "true" : undefined}
      onclick={() => onselect(leaf.action)}
    >
      <span class="min-w-0 flex-1">
        <code class="block truncate text-[0.8125rem]">{leaf.leafName}</code>
        {#if leaf.action.description}
          <span class="block truncate text-xs text-base-content/55">
            {leaf.action.description}
          </span>
        {/if}
      </span>
      <span
        class={[
          "shrink-0 rounded px-1.5 py-0.5 text-[0.6875rem] font-medium",
          badge.tone,
        ]}
      >
        {badge.short}
      </span>
    </button>
  </li>
{/snippet}

{#snippet branchNode(branch: ApiTreeBranch<T>)}
  {@const open = isExpanded(branch.path)}
  <li class="space-y-0.5">
    <button
      type="button"
      class="flex w-full items-center gap-1.5 rounded-md px-1.5 py-1 text-left text-sm font-medium text-base-content/80 hover:bg-base-200/70 hover:text-base-content"
      aria-expanded={open}
      onclick={() => toggleBranch(branch.path)}
    >
      <Icon
        name="chevronDown"
        size={13}
        class={`shrink-0 text-base-content/50 transition-transform ${open ? "" : "-rotate-90"}`}
      />
      <span class="truncate">{branch.segment}</span>
      <span
        class="ml-auto shrink-0 text-xs font-normal tabular-nums text-base-content/50"
      >
        {branch.totalCount}
      </span>
    </button>
    {#if open}
      <ul class="ml-3 space-y-0.5 border-l border-base-300 pl-2">
        {#each branch.branches as child (child.path)}
          {@render branchNode(child)}
        {/each}
        {#each branch.leaves as leaf (leaf.key)}
          {@render leafRow(leaf)}
        {/each}
      </ul>
    {/if}
  </li>
{/snippet}

{#if tree.totalCount === 0}
  <p class="px-2 py-6 text-center text-sm text-base-content/60">
    No actions match.
  </p>
{:else}
  {#if tree.allBranchPaths.length > 0 && !forceExpanded}
    <div
      class="mb-2 flex items-center justify-between px-1 text-xs text-base-content/55"
    >
      <span class="tabular-nums">{tree.totalCount} actions</span>
      <div class="flex items-center gap-2">
        <button
          type="button"
          class="hover:text-base-content hover:underline"
          onclick={expandAll}>Expand all</button
        >
        <span aria-hidden="true">·</span>
        <button
          type="button"
          class="hover:text-base-content hover:underline"
          onclick={collapseAll}>Collapse</button
        >
      </div>
    </div>
  {/if}
  <ul class="space-y-0.5" aria-label="Actions tree">
    {#each tree.branches as branch (branch.path)}
      {@render branchNode(branch)}
    {/each}
    {#each tree.leaves as leaf (leaf.key)}
      {@render leafRow(leaf)}
    {/each}
  </ul>
{/if}
