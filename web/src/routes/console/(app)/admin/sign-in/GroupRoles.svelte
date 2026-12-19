<script lang="ts">
  import { onMount } from "svelte";
  import type { apis } from "$lib/trellis-apis";
  import { getTrellis } from "$lib/trellis";
  import { getConsoleAuthority } from "$lib/console/authority.svelte.ts";
  import { canPerform } from "$lib/console/operations.ts";
  import { isUncertainError } from "$lib/console/mutation.ts";
  import { projectConsoleError } from "$lib/console/display_value.ts";
  import { traverseAll } from "$lib/console/paging.ts";
  import RolePicker from "$lib/components/RolePicker.svelte";
  import Notice from "$lib/components/Notice.svelte";
  import { newId } from "@oatscenter/trellis";

  type Mapping = apis.auth.OIDCRoleMappingsListOutput["items"][number];
  type Role = apis.auth.RolesListOutput["items"][number];

  /** Roles people get from the groups this provider says they are in. */
  let {
    providerId,
    claim,
  }: {
    providerId: Mapping["providerId"];
    /** Where the provider lists groups; empty means it gives none. */
    claim: string;
  } = $props();

  const trellis = getTrellis();
  const authority = getConsoleAuthority();
  let mappings = $state.raw<Mapping[]>([]);
  let roles = $state.raw<Role[]>([]);
  let capabilities = $state.raw<
    readonly apis.auth.CapabilitiesListOutput["items"][number][]
  >([]);
  let group = $state("");
  let chosen = $state<string[]>([]);
  let busy = $state(false);
  let loaded = $state(false);
  let saved = $state(0);
  let error = $state<string | null>(null);

  const editable = $derived(
    canPerform(authority.authority, "oidcRoleMappingsPut"),
  );
  const titles = $derived(
    new Map(roles.map((role) => [role.roleId, role.title])),
  );

  async function load(): Promise<void> {
    const [listed, available, catalog] = await Promise.all([
      traverseAll(async (page) => {
        const response = await trellis
          .oidcRoleMappingsList({ providerId, page })
          .orThrow();
        return { items: response.items, cursor: response.page.nextCursor };
      }),
      traverseAll(async (page) => {
        const response = await trellis.rolesList({ page }).orThrow();
        return { items: response.items, cursor: response.page.nextCursor };
      }),
      canPerform(authority.authority, "capabilitiesList") && editable
        ? traverseAll(async (page) => {
            const response = await trellis.capabilitiesList({ page }).orThrow();
            return { items: response.items, cursor: response.page.nextCursor };
          })
        : null,
    ]);
    if (!listed.complete) throw listed.error;
    mappings = [...listed.items];
    capabilities = catalog?.items ?? [];
    roles = [...available.items];
    loaded = available.complete;
    if (available.complete) {
      chosen = chosen.filter((id) => roles.some((role) => role.roleId === id));
    } else if (editable) {
      error = projectConsoleError(available.error).message;
    }
  }

  async function run(work: () => Promise<void>): Promise<void> {
    if (busy) return;
    busy = true;
    error = null;
    try {
      await work();
      await load();
    } catch (cause) {
      const uncertain = isUncertainError(cause);
      error = uncertain
        ? "We couldn't confirm the change. Reload before trying again."
        : projectConsoleError(cause).message;
      // A refusal means the mappings changed since they were read; show them
      // as they are now. The group and roles typed stay.
      if (!uncertain) await load().catch(() => {});
    } finally {
      busy = false;
    }
  }

  function add(): Promise<void> {
    return run(async () => {
      await trellis
        .oidcRoleMappingsPut({
          providerId,
          externalRole: group.trim(),
          roleIds: roles
            .filter((role) => chosen.includes(role.roleId))
            .map((role) => role.roleId),
          expectedRevision: 0n,
          idempotencyKey: newId("idempotencyKey"),
        })
        .orThrow();
      group = "";
      chosen = [];
      saved++;
    });
  }

  function remove(mapping: Mapping): Promise<void> {
    return run(async () => {
      await trellis
        .oidcRoleMappingsDelete({
          mappingId: mapping.mappingId,
          expectedRevision: mapping.revision,
          idempotencyKey: newId("idempotencyKey"),
        })
        .orThrow();
    });
  }

  onMount(() => {
    load().catch((cause) => (error = projectConsoleError(cause).message));
  });
</script>

<div class="space-y-3">
  <div>
    <span class="trellis-field-label">Roles from groups</span>
    <p class="trellis-field-help">
      Users in a group at this provider get these roles while they sign in with
      it.
    </p>
  </div>
  {#if error}<Notice variant="error">{error}</Notice>{/if}
  {#if mappings.length}
    <ul class="divide-y divide-base-300 rounded border border-base-300">
      {#each mappings as mapping (mapping.mappingId)}
        <li class="flex items-center justify-between gap-3 px-3 py-2 text-sm">
          <span
            ><span class="font-mono">{mapping.externalRole}</span> →
            {mapping.roleIds
              .map(
                (roleId) =>
                  titles.get(roleId) ??
                  (loaded ? "Removed role" : "Role unavailable"),
              )
              .join(", ")}</span
          >
          {#if canPerform(authority.authority, "oidcRoleMappingsDelete")}<button
              type="button"
              class="btn btn-ghost btn-xs"
              disabled={busy}
              aria-label={`Remove ${mapping.externalRole}`}
              onclick={() => void remove(mapping)}>Remove</button
            >{/if}
        </li>
      {/each}
    </ul>
  {/if}
  {#if !claim}
    <p class="text-sm">Set a groups claim under More settings to give roles.</p>
  {:else if editable && loaded}
    <div class="space-y-2 rounded border border-base-300 p-3">
      <label class="trellis-field"
        ><span class="trellis-field-label">Group</span><input
          class="input input-sm w-full font-mono"
          disabled={busy}
          bind:value={group}
          placeholder="engineering"
        /></label
      >
      <fieldset class="space-y-1">
        <legend class="trellis-field-label">Custom roles</legend>
        {#key saved}<RolePicker
            apiRoles={false}
            {roles}
            {capabilities}
            bind:selected={chosen}
            disabled={busy}
          />{/key}
      </fieldset>
      <button
        type="button"
        class="btn btn-sm"
        disabled={busy || !group.trim() || chosen.length === 0}
        onclick={() => void add()}>Add group</button
      >
    </div>
  {/if}
</div>
