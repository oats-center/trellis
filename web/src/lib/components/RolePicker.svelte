<script lang="ts">
  import type { apis } from "$lib/trellis-apis";
  import { capabilityArea } from "$lib/console/capability_areas.ts";
  import { isAdministrativeCapability } from "$lib/control-panel.ts";
  import AccessFilter from "./AccessFilter.svelte";
  import Icon from "./Icon.svelte";

  type Role = apis.auth.RolesListOutput["items"][number];
  type Capability = apis.auth.CapabilitiesListOutput["items"][number];
  type Choice = {
    id: string;
    title: string;
    description: string;
    section: string;
    api: string;
    includes: { id: string; label: string }[];
    legacyAccess?: boolean;
    admin: boolean;
    held: boolean;
  };
  let {
    roles = [],
    capabilities = [],
    keyRoles = [],
    routes,
    selected = $bindable(),
    disabled = false,
    apiRoles = true,
    held = [],
    assigned = [],
  }: {
    roles?: readonly Role[];
    capabilities?: readonly Capability[];
    keyRoles?: Readonly<apis.auth.HttpKeysScopeOutput["capabilities"]>;
    routes?: ReadonlyMap<string, string[]>;
    selected: string[];
    disabled?: boolean;
    apiRoles?: boolean;
    held?: readonly string[];
    assigned?: readonly string[];
  } = $props();
  let search = $state("");
  let reviewing = $state(false);
  let closed = $state<string[]>([]);
  const catalog = $derived(
    new Map<string, Capability>(
      capabilities.map((item) => [item.identity.capabilityId, item]),
    ),
  );
  const options = $derived.by(() => {
    const choices: Choice[] = [];
    for (const role of roles) {
      let admin = false;
      let legacyAccess = false;
      const includes = role.capabilities.map((ref) => {
        const item = catalog.get(ref.capabilityId);
        if (
          !item ||
          item.identity.identityGeneration !== ref.identityGeneration
        )
          return { id: ref.capabilityId, label: "Role details unavailable" };
        legacyAccess ||= item.kind !== "group";
        admin ||=
          isAdministrativeCapability(ref.capabilityId) ||
          item.members.some(isAdministrativeCapability);
        return {
          id: ref.capabilityId,
          label: capabilityArea(ref.capabilityId).api + " · " + item.title,
        };
      });
      choices.push({
        id: role.roleId,
        title: role.title,
        description: role.description,
        section: "",
        api: "Custom roles",
        legacyAccess,
        includes,
        admin,
        held: false,
      });
    }
    for (const role of keyRoles) {
      const id = role.capabilityId;
      choices.push({
        id,
        title: role.title || role.grants,
        description: role.title ? role.grants : "",
        api: capabilityArea(id).api,
        section: id.split(":")[0]!,
        includes: [...new Set(routes?.get(id))].map((label) => ({
          id: label,
          label,
        })),
        admin: false,
        held: false,
      });
    }
    if (apiRoles)
      for (const item of capabilities) {
        const id = item.identity.capabilityId;
        if (assigned.includes(id) || id.endsWith(":public")) continue;
        const legacy = item.kind !== "group";
        if (legacy && !selected.includes(id)) continue;
        const api = capabilityArea(id).api;
        const includes = item.members.flatMap((member) => {
          const child = catalog.get(member);
          return child?.kind === "group"
            ? [{ id: member, label: child.title }]
            : [];
        });
        choices.push({
          id,
          title: legacy ? api + " · " + item.title : item.title,
          description: item.description,
          section: legacy ? "existing" : item.apiId,
          api: legacy ? "Existing access" : api,
          includes,
          admin:
            isAdministrativeCapability(id) ||
            item.members.some(isAdministrativeCapability),
          held: held.includes(id),
        });
      }
    const duplicates = new Map<string, Set<string>>();
    const names = new Map<string, number>();
    for (const item of choices) {
      const sections = duplicates.get(item.api) ?? new Set<string>();
      sections.add(item.section);
      duplicates.set(item.api, sections);
      names.set(item.title, (names.get(item.title) ?? 0) + 1);
    }
    return choices
      .map((item) => {
        const api =
          duplicates.get(item.api)!.size > 1
            ? item.api + " (" + item.section + ")"
            : item.api;
        const label =
          names.get(item.title)! > 1
            ? item.title + " · " + (item.section ? api : item.id.slice(-6))
            : item.title;
        return {
          ...item,
          api,
          label,
          terms: [
            label,
            api,
            item.description,
            ...item.includes.map((entry) => entry.label),
          ]
            .join(" ")
            .toLowerCase(),
        };
      })
      .sort(
        (a, b) =>
          Number(!!a.section) - Number(!!b.section) ||
          a.api.localeCompare(b.api) ||
          a.label.localeCompare(b.label),
      );
  });
  const groups = $derived.by(() => {
    const term = search.trim().toLowerCase();
    const sections = new Map<string, typeof options>();
    for (const item of options) {
      if (reviewing && !selected.includes(item.id)) continue;
      if (term && !item.terms.includes(term)) continue;
      const rows = sections.get(item.section) ?? [];
      rows.push(item);
      sections.set(item.section, rows);
    }
    return [...sections];
  });
  const included = $derived.by(() => {
    const by = new Map<string, string>();
    for (const role of roles) {
      if (!selected.includes(role.roleId)) continue;
      for (const ref of role.capabilities) {
        const item = catalog.get(ref.capabilityId);
        if (item?.identity.identityGeneration !== ref.identityGeneration)
          continue;
        by.set(ref.capabilityId, role.title);
        for (const member of item.members) by.set(member, role.title);
      }
    }
    for (const item of capabilities)
      if (selected.includes(item.identity.capabilityId))
        for (const member of item.members) by.set(member, item.title);
    return by;
  });
  const count = $derived(
    options.filter((item) => selected.includes(item.id)).length,
  );
</script>

{#if !options.length}
  <p class="text-sm text-base-content/70">No roles available to add.</p>
{:else}
  <div class="space-y-2">
    <AccessFilter {count} bind:search bind:reviewing />
    <div class="choices" role="group" aria-label="Available roles">
      {#each groups as [section, items] (section)}
        {@const open =
          reviewing || !!search.trim() || !closed.includes(section)}
        {@const api = items[0]!.api}
        <div role="group" aria-label={api}>
          {#if reviewing || search.trim()}
            <div class="bg-base-200 px-3 py-2 font-semibold">{api}</div>
          {:else}
            <button
              type="button"
              class="category"
              aria-expanded={open}
              onclick={() =>
                (closed = open
                  ? [...closed, section]
                  : closed.filter((id) => id !== section))}
            >
              <Icon
                name={open ? "chevronDown" : "chevronRight"}
                size={14}
              />{api}
              <span class="ml-auto font-normal text-base-content/65"
                >{items.length} {items.length === 1 ? "role" : "roles"}</span
              >
            </button>
          {/if}
          {#if open}
            {#each items as item (item.id)}
              {@const chosen = selected.includes(item.id)}
              {@const inherited = !chosen && included.get(item.id)}
              <div class="option" class:chosen>
                <label>
                  <input
                    type="checkbox"
                    class="checkbox checkbox-sm mt-0.5"
                    aria-label={item.label}
                    checked={chosen || item.held || !!inherited}
                    disabled={disabled || item.held || !!inherited}
                    onchange={() =>
                      (selected = chosen
                        ? selected.filter((id) => id !== item.id)
                        : [...selected, item.id])}
                  />
                  <span class="min-w-0">
                    <span class="flex flex-wrap items-center gap-x-2">
                      <strong>{item.label}</strong>
                      {#if item.admin}<span class="admin"
                          ><Icon name="shield" size={13} />Administrative access</span
                        >{/if}
                    </span>
                    {#if item.description}<span class="description"
                        >{item.description}</span
                      >{/if}
                    {#if item.held}<span class="text-xs text-base-content/70"
                        >Already has this role</span
                      >{:else if inherited}<span
                        class="text-xs text-base-content/70"
                        >Included in {inherited}</span
                      >{/if}
                  </span>
                </label>
                {#if item.includes.length}
                  <details>
                    <summary
                      aria-label={(routes ? "Routes for " : "Roles in ") +
                        item.label}
                    >
                      <Icon
                        name="chevronRight"
                        size={13}
                      />{#if item.legacyAccess}Access details{:else}Includes {item
                          .includes.length}
                        {routes
                          ? item.includes.length === 1
                            ? "route"
                            : "routes"
                          : item.includes.length === 1
                            ? "role"
                            : "roles"}{/if}
                    </summary>
                    <ul>
                      {#each item.includes as entry (entry.id)}<li>
                          {entry.label}
                        </li>{/each}
                    </ul>
                  </details>
                {/if}
              </div>
            {/each}
          {/if}
        </div>
      {:else}
        <p class="p-4 text-sm text-base-content/70">
          {reviewing ? "No roles selected." : "No roles match your search."}
          <button
            type="button"
            class="link"
            onclick={() => {
              reviewing = false;
              search = "";
            }}>Show all roles</button
          >
        </p>
      {/each}
    </div>
  </div>
{/if}

<style>
  .choices {
    border: 1px solid var(--color-base-300);
    border-radius: var(--radius-field);
    overflow: auto;
    max-height: min(32rem, 60svh);
    font-size: 0.875rem;
    overflow-wrap: anywhere;
  }
  .option + .option,
  .choices > * + * {
    border-top: 1px solid var(--color-base-300);
  }
  .category,
  .admin,
  summary {
    display: flex;
    align-items: center;
    gap: 0.38rem;
  }
  .category {
    width: 100%;
    padding: 0.55rem 0.75rem;
    text-align: left;
    background: var(--color-base-200);
    font-weight: 600;
    cursor: pointer;
  }
  .option {
    padding-bottom: 0.6rem;
  }
  .option:hover {
    background: color-mix(in oklab, var(--color-base-200) 64%, transparent);
  }
  .option.chosen {
    background: color-mix(
      in oklab,
      var(--color-primary) 9%,
      var(--color-base-100)
    );
  }
  label {
    display: flex;
    gap: 0.7rem;
    padding: 0.7rem 0.85rem 0.1rem;
    cursor: pointer;
  }
  strong {
    font-weight: 600;
  }
  .admin {
    font-size: 0.75rem;
    font-weight: 500;
  }
  .description {
    display: block;
    margin-top: 0.1rem;
    font-size: 0.8125rem;
    opacity: 0.78;
  }
  details {
    display: block;
    margin: 0.15rem 0.8rem 0 2.8rem;
    font-size: 0.78rem;
  }
  summary {
    width: fit-content;
    cursor: pointer;
    list-style: none;
  }
  summary::-webkit-details-marker {
    display: none;
  }
  summary:hover {
    text-decoration: underline;
  }
  details[open] summary :global(svg) {
    transform: rotate(90deg);
  }
  ul {
    padding: 0.35rem 0 0 1.15rem;
    line-height: 1.7;
  }
</style>
