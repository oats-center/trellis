<script lang="ts">
  import type { apis } from "$lib/trellis-apis";
  import { capabilityArea } from "$lib/console/capability_areas.ts";
  import { isAdministrativeCapability } from "$lib/control-panel.ts";
  import AccessFilter from "./AccessFilter.svelte";
  import Icon from "./Icon.svelte";

  type Role = apis.auth.RolesListOutput["items"][number];
  type Capability = apis.auth.CapabilitiesListOutput["items"][number];
  let {
    roles,
    capabilities,
    selected = $bindable(),
    disabled = false,
  }: {
    roles: readonly Role[];
    capabilities: readonly Capability[];
    selected: Role["roleId"][];
    disabled?: boolean;
  } = $props();
  let search = $state("");
  let reviewing = $state(false);
  let closed = $state<string[]>([]);
  const catalog = $derived(
    new Map(capabilities.map((item) => [item.identity.capabilityId, item])),
  );
  // A role may cover several APIs. Keep a single choice for it and show the
  // actual permission names, even when the role has no description.
  const options = $derived.by(() => {
    const titles = new Map<string, number>();
    const apiIds = new Map<string, Set<string>>();
    for (const role of roles)
      for (const { capabilityId } of role.capabilities) {
        const title = capabilityArea(capabilityId).api;
        const ids = apiIds.get(title) ?? new Set<string>();
        ids.add(capabilityId.split(":")[0]!);
        apiIds.set(title, ids);
      }
    for (const role of roles)
      titles.set(role.title, (titles.get(role.title) ?? 0) + 1);
    return roles
      .map((role) => {
        const areas = new Map<string, string>();
        const terms = [role.title, role.description];
        let admin = false;
        const permissions = role.capabilities.map(
          ({ capabilityId, identityGeneration }) => {
            const item = catalog.get(capabilityId);
            const area = capabilityArea(capabilityId);
            const api = capabilityId.split(":")[0]!;
            const name =
              apiIds.get(area.api)!.size > 1
                ? area.api + " (" + api + ")"
                : area.api;
            areas.set(api, name);
            terms.push(name, area.title, capabilityId);
            admin ||= isAdministrativeCapability(capabilityId);
            if (
              !item ||
              item.identity.identityGeneration !== identityGeneration
            )
              return {
                api: name,
                title: "Permission details unavailable",
              };
            admin ||= item.members.some(isAdministrativeCapability);
            const members = item.members.map(
              (member) =>
                catalog.get(member)?.title ?? "Permission unavailable",
            );
            terms.push(item.title, item.description, ...members);
            return { api: name, title: item.title, members };
          },
        );
        const api =
          areas.size === 1
            ? [...areas.values()][0]!
            : areas.size
              ? "Multiple APIs"
              : "No permissions";
        const label =
          titles.get(role.title)! > 1
            ? role.title + " · " + role.roleId.slice(-6)
            : role.title;
        return {
          role,
          label,
          api,
          admin,
          permissions,
          terms: terms.join(" ").toLowerCase(),
        };
      })
      .sort((a, b) => a.label.localeCompare(b.label));
  });
  const groups = $derived.by(() => {
    const term = search.trim().toLowerCase();
    const sections = new Map<string, typeof options>();
    for (const option of options) {
      if (reviewing && !selected.includes(option.role.roleId)) continue;
      if (term && !option.terms.includes(term)) continue;
      const key = option.api;
      const rows = sections.get(key) ?? [];
      rows.push(option);
      sections.set(key, rows);
    }
    return [...sections].sort(([a], [b]) => a.localeCompare(b));
  });
  const categories = $derived(new Set(options.map((o) => o.api)).size > 1);
</script>

{#if !roles.length}
  <p class="text-sm text-base-content/70">No roles available to add.</p>
{:else}
  <div class="space-y-2">
    <AccessFilter
      kind="roles"
      count={selected.length}
      bind:search
      bind:reviewing
    />
    <div class="choices" role="group" aria-label="Available roles">
      {#each groups as [api, items] (api)}
        {@const open =
          !categories || !!search.trim() || reviewing || !closed.includes(api)}
        {#if categories && !search.trim() && !reviewing}
          <button
            type="button"
            class="category"
            aria-expanded={open}
            onclick={() =>
              (closed = open
                ? [...closed, api]
                : closed.filter((name) => name !== api))}
          >
            <Icon name={open ? "chevronDown" : "chevronRight"} size={14} />
            {api}
            <span class="ml-auto font-normal text-base-content/65"
              >{items.length} {items.length === 1 ? "role" : "roles"}</span
            >
          </button>
        {/if}
        {#if open}
          {#each items as { role, label, admin, permissions } (role.roleId)}
            {@const chosen = selected.includes(role.roleId)}
            <div class="option" class:chosen>
              <label>
                <input
                  type="checkbox"
                  class="checkbox checkbox-sm mt-0.5"
                  aria-label={label}
                  checked={chosen}
                  {disabled}
                  onchange={() =>
                    (selected = chosen
                      ? selected.filter((id) => id !== role.roleId)
                      : [...selected, role.roleId])}
                />
                <span class="min-w-0">
                  <span class="flex flex-wrap items-center gap-x-2">
                    <strong>{label}</strong>
                    {#if admin}<span class="admin"
                        ><Icon name="shield" size={13} />Administrative access</span
                      >{/if}
                  </span>
                  {#if role.description}<span class="description"
                      >{role.description}</span
                    >{/if}
                </span>
              </label>
              {#if permissions.length}
                <details>
                  <summary aria-label={"Permissions in " + label}>
                    <Icon name="chevronRight" size={13} />{permissions.length}
                    {permissions.length === 1 ? "permission" : "permissions"}
                  </summary>
                  <ul>
                    {#each permissions as permission}
                      <li>
                        <span class="text-base-content/65"
                          >{permission.api}</span
                        >
                        · {permission.title}
                        {#if permission.members?.length}
                          <span class="block pl-3 text-base-content/75"
                            >{permission.members.join(", ")}</span
                          >
                        {/if}
                      </li>
                    {/each}
                  </ul>
                </details>
              {:else}<small>No permissions</small>{/if}
            </div>
          {/each}
        {/if}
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
  details,
  small {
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
