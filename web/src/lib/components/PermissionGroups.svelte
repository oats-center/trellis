<script lang="ts">
  import type { apis } from "$lib/trellis-apis";
  import AccessFilter from "./AccessFilter.svelte";
  import Icon from "./Icon.svelte";
  import { capabilityArea } from "$lib/console/capability_areas.ts";
  import {
    classifyScope,
    inferWorkspaceLabel,
    matchesScopeFilter,
    type ConsoleScope,
    type ScopeFilter,
  } from "$lib/console/scope.ts";

  type Capability = apis.auth.CapabilitiesListOutput["items"][number];

  type Props = {
    capabilities: readonly Capability[];
    selected: string[];
    /** What the person already has some other way; shown, not chosen. */
    held?: readonly string[];
    disabled?: boolean;
  };

  let {
    capabilities,
    selected = $bindable(),
    held = [],
    disabled = false,
  }: Props = $props();
  let expanded = $state<string[]>([]);
  let scopeFilter = $state<ScopeFilter>("all");
  let search = $state("");
  let reviewing = $state(false);
  const chosen = $derived(new Set(selected));
  const countSelected = $derived(
    capabilities.filter((item) => chosen.has(item.identity.capabilityId))
      .length,
  );
  const filtered = $derived(reviewing || !!search.trim());

  // A chosen or held group brings its members along.
  const groupOf = $derived.by(() => {
    const groups = new Map<string, string>();
    for (const capability of capabilities)
      if (
        capability.kind === "group" &&
        (selected.includes(capability.identity.capabilityId) ||
          held.includes(capability.identity.capabilityId))
      )
        for (const member of capability.members)
          if (!groups.has(member)) groups.set(member, capability.title);
    return groups;
  });

  function status(item: Capability): {
    checked: boolean;
    fixed: boolean;
    note?: string;
  } {
    const id = item.identity.capabilityId;
    if (selected.includes(id)) return { checked: true, fixed: false };
    if (held.includes(id))
      return { checked: true, fixed: true, note: "Already has this" };
    const group = groupOf.get(id);
    if (group)
      return { checked: true, fixed: true, note: `Included in ${group}` };
    return { checked: false, fixed: false };
  }

  function included(item: Capability): number {
    return item.members.filter(
      (member) =>
        selected.includes(member) ||
        held.includes(member) ||
        groupOf.has(member),
    ).length;
  }

  // One section per API. Its groups are the usual choice; single
  // permissions wait under "More" for one-off needs.
  const allSections = $derived.by(() => {
    const byApi = new Map<
      string,
      {
        id: string;
        title: string;
        scope: ConsoleScope;
        groups: Capability[];
        singles: Capability[];
      }
    >();
    for (const capability of capabilities) {
      const id = capability.identity.capabilityId;
      const api = id.slice(0, Math.max(0, id.indexOf(":")));
      const section = byApi.get(api) ?? {
        id: api,
        title: capabilityArea(id).api,
        scope: classifyScope(api, id),
        groups: [],
        singles: [],
      };
      (capability.kind === "group" ? section.groups : section.singles).push(
        capability,
      );
      byApi.set(api, section);
    }
    const byTitle = (a: Capability, b: Capability) =>
      a.title.localeCompare(b.title);
    return [...byApi.values()]
      .map((section) => ({
        ...section,
        groups: section.groups.toSorted(byTitle),
        singles: section.singles.toSorted(
          (a, b) =>
            capabilityArea(a.identity.capabilityId).title.localeCompare(
              capabilityArea(b.identity.capabilityId).title,
            ) || byTitle(a, b),
        ),
      }))
      .sort(
        (a, b) =>
          (a.scope === b.scope ? 0 : a.scope === "domain" ? -1 : 1) ||
          a.title.localeCompare(b.title) ||
          a.id.localeCompare(b.id),
      );
  });

  const workspaceLabel = $derived(
    inferWorkspaceLabel(
      capabilities.map((c) => c.identity.capabilityId),
      "Workspace",
    ),
  );
  const hasBothScopes = $derived.by(() => {
    let hasDomain = false;
    let hasSystem = false;
    for (const capability of capabilities) {
      const s = classifyScope(capability.identity.capabilityId);
      if (s === "domain") hasDomain = true;
      else hasSystem = true;
      if (hasDomain && hasSystem) return true;
    }
    return false;
  });
  const scopedBuckets = $derived.by(() => {
    const term = search.trim().toLowerCase();
    const matches = (item: Capability) => {
      const id = item.identity.capabilityId;
      if (reviewing) return chosen.has(id);
      if (!term) return true;
      const area = capabilityArea(id);
      return [area.api, area.title, item.title, item.description, id]
        .join(" ")
        .toLowerCase()
        .includes(term);
    };
    const sections = allSections
      .filter(
        (section) =>
          reviewing || matchesScopeFilter(section.scope, scopeFilter),
      )
      .map((section) => ({
        ...section,
        groups: section.groups.filter(matches),
        singles: section.singles.filter(matches),
      }))
      .filter((section) => section.groups.length || section.singles.length);
    const domain = sections.filter((s) => s.scope === "domain");
    const system = sections.filter((s) => s.scope === "system");
    return [
      ...(domain.length > 0
        ? [{ key: "domain" as const, title: workspaceLabel, sections: domain }]
        : []),
      ...(system.length > 0
        ? [
            {
              key: "system" as const,
              title: "System (Trellis)",
              sections: system,
            },
          ]
        : []),
    ];
  });

  const sharedTitles = $derived.by(() => {
    const seen = new Set<string>();
    const shared = new Set<string>();
    for (const section of allSections) {
      if (seen.has(section.title)) shared.add(section.title);
      else seen.add(section.title);
    }
    return shared;
  });

  function toggle(item: Capability, on: boolean): void {
    const id = item.identity.capabilityId;
    // Choosing a group makes its separately chosen members redundant.
    selected = on
      ? [...selected.filter((value) => !item.members.includes(value)), id]
      : selected.filter((value) => value !== id);
  }
</script>

{#snippet choice(item: Capability, inset: boolean)}
  {@const current = status(item)}
  {@const some = item.kind === "group" ? included(item) : 0}
  <label
    class={[
      "flex items-start gap-3 py-2 pr-4",
      current.checked && !current.fixed && "bg-primary/10",
      current.fixed ? "cursor-default" : "cursor-pointer",
      inset ? "pl-11" : "pl-4",
    ]}
  >
    <input
      type="checkbox"
      class="checkbox checkbox-sm mt-0.5"
      checked={current.checked}
      indeterminate={!current.checked && some > 0}
      disabled={disabled || current.fixed}
      onchange={(event) => toggle(item, event.currentTarget.checked)}
    />
    <span class="min-w-0 break-words">
      <span class="block text-sm font-medium">{item.title}</span>
      <span class="block text-xs text-base-content/60">{item.description}</span>
      {#if current.note}<span class="block text-xs text-base-content/60"
          >{current.note}</span
        >{:else if item.kind === "group"}<span
          class="block text-xs text-base-content/60"
          >{#if some && !current.checked}{some} of {item.members.length} already included{:else}Includes
            {item.members.length}
            {item.members.length === 1
              ? "permission"
              : "permissions"}{/if}</span
        >{/if}
    </span>
  </label>
{/snippet}

<div class="space-y-3">
  <AccessFilter
    kind="permissions"
    count={countSelected}
    bind:search
    bind:reviewing
  />
  {#if hasBothScopes && !reviewing}
    <div class="trellis-segment" role="group" aria-label="Permission scope">
      {#each [["all", "All"], ["domain", workspaceLabel], ["system", "System (Trellis)"]] as const as [val, label] (val)}
        <button
          type="button"
          class={scopeFilter === val ? "active" : ""}
          aria-pressed={scopeFilter === val}
          onclick={() => (scopeFilter = val)}>{label}</button
        >
      {/each}
    </div>
  {/if}

  {#if scopedBuckets.length === 0}
    <p
      class="rounded-box border border-base-300 px-4 py-6 text-center text-sm text-base-content/60"
    >
      {reviewing
        ? "No permissions selected."
        : "No permissions match this filter."}
      <button
        type="button"
        class="link"
        onclick={() => {
          scopeFilter = "all";
          search = "";
          reviewing = false;
        }}>Show all permissions</button
      >
    </p>
  {:else}
    {#each scopedBuckets as bucket (bucket.key)}
      <div class="space-y-2">
        {#if hasBothScopes}
          <div class="flex items-center justify-between gap-2 px-1">
            <h3 class="trellis-eyebrow">{bucket.title}</h3>
            <span class="text-xs text-base-content/55 tabular-nums">
              {bucket.sections.length}
              {bucket.sections.length === 1 ? "API" : "APIs"}
            </span>
          </div>
        {/if}
        <ul class="divide-y divide-base-300 rounded-box border border-base-300">
          {#each bucket.sections as section (section.id)}
            {@const total = section.groups.length + section.singles.length}
            {@const count = [...section.groups, ...section.singles].filter(
              (item) => selected.includes(item.identity.capabilityId),
            ).length}
            {@const open = expanded.includes(section.id) || filtered}
            <li
              role="group"
              aria-label={sharedTitles.has(section.title)
                ? `${section.title} (${section.id})`
                : section.title}
            >
              <details open>
                <summary
                  class="flex cursor-pointer list-none items-center gap-2 bg-base-200 px-3 py-2 text-sm hover:bg-base-300"
                >
                  <Icon name="chevronRight" size={14} />
                  <span class="min-w-0 break-words font-semibold"
                    >{section.title}
                    {#if sharedTitles.has(section.title)}
                      <span
                        class="block break-all font-mono text-xs font-normal text-base-content/70"
                        >{section.id}</span
                      >
                    {/if}
                  </span>
                  <span
                    class="ml-auto shrink-0 text-base-content/70 tabular-nums"
                    >{count
                      ? count + " selected"
                      : total + (total === 1 ? " option" : " options")}</span
                  >
                </summary>
                {#each section.groups as item (item.identity.capabilityId)}
                  {@render choice(item, false)}
                {/each}
                {#if !filtered && section.groups.length && section.singles.length}
                  <button
                    type="button"
                    class="flex w-full items-center gap-2 px-4 py-2 text-left text-xs font-medium text-base-content/65 hover:text-base-content"
                    aria-expanded={open}
                    onclick={() =>
                      (expanded = open
                        ? expanded.filter((id) => id !== section.id)
                        : [...expanded, section.id])}
                  >
                    <Icon
                      name={open ? "chevronDown" : "chevronRight"}
                      size={13}
                    />
                    {open ? "Hide" : "Show"} individual permissions ( {section
                      .singles.length})
                  </button>
                {/if}
                {#if !section.groups.length || open}
                  <div
                    class={section.groups.length
                      ? "bg-base-200/40 pb-1"
                      : "pb-1"}
                  >
                    {#each section.singles as item (item.identity.capabilityId)}
                      {@render choice(item, section.groups.length > 0)}
                    {/each}
                  </div>
                {/if}
              </details>
            </li>
          {/each}
        </ul>
      </div>
    {/each}
  {/if}
</div>

<style>
  summary::-webkit-details-marker {
    display: none;
  }
  details[open] summary :global(svg) {
    transform: rotate(90deg);
  }
</style>
