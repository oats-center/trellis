<script lang="ts">
  import Icon from "./Icon.svelte";
  import RolePicker from "./RolePicker.svelte";
  import PermissionGroups from "./PermissionGroups.svelte";
  import { capabilityArea } from "$lib/console/capability_areas.ts";
  import { onDestroy, untrack } from "svelte";
  import { apis } from "$lib/trellis-apis";
  import { getTrellis } from "$lib/trellis";
  import { getConsoleAuthority } from "$lib/console/authority.svelte.ts";
  import { canPerform } from "$lib/console/operations.ts";
  import { traverseAll } from "$lib/console/paging.ts";
  import { RequestScope } from "$lib/console/request_scope.ts";
  import { classifyMutationError } from "$lib/console/mutation.ts";
  import { projectConsoleError } from "$lib/console/display_value.ts";
  import { formatDate } from "$lib/format.ts";
  import Panel from "./Panel.svelte";
  import Notice from "./Notice.svelte";
  import LoadingState from "./LoadingState.svelte";
  import { newId } from "@oatscenter/trellis";

  let { principalId }: { principalId: apis.auth.UsersGetInput["userId"] } =
    $props();
  const trellis = getTrellis();
  const authority = getConsoleAuthority();
  const scope = new RequestScope("user-access");
  let grants = $state.raw<
    readonly apis.auth.CapabilityGrantsListOutput["items"][number][]
  >([]);
  let assignments = $state.raw<
    readonly apis.auth.RoleAssignmentsListOutput["items"][number][]
  >([]);
  let capabilities = $state.raw<
    readonly apis.auth.CapabilitiesListOutput["items"][number][]
  >([]);
  let roles = $state.raw<readonly apis.auth.RolesListOutput["items"][number][]>(
    [],
  );
  // Everything the person has, however they have it.
  let held = $state.raw<readonly string[]>([]);
  type Role = apis.auth.RolesListOutput["items"][number];
  let addingRoles = $state(false);
  let chosenRoles = $state<Role["roleId"][]>([]);
  const available = $derived(
    roles.filter(
      (role) =>
        !assignments.some((assignment) => assignment.roleId === role.roleId),
    ),
  );
  let expiresAt = $state("");
  let loading = $state(true);
  let busy = $state(false);
  let uncertain = $state(false);
  let error = $state<string | null>(null);
  // Why the last change was refused; the lists stay usable.
  let actionError = $state<string | null>(null);

  async function load(): Promise<void> {
    const id = principalId;
    const token = scope.begin();
    loading = true;
    error = null;
    try {
      const results = await Promise.all([
        traverseAll(async (page) => {
          if (!scope.isCurrent(token))
            throw new Error("Access read superseded.");
          const response = await trellis
            .capabilityGrantsList({ principalId: id, page })
            .orThrow();
          return { items: response.items, cursor: response.page.nextCursor };
        }),
        traverseAll(async (page) => {
          if (!scope.isCurrent(token))
            throw new Error("Access read superseded.");
          const response = await trellis
            .roleAssignmentsList({ principalId: id, page })
            .orThrow();
          return { items: response.items, cursor: response.page.nextCursor };
        }),
        traverseAll(async (page) => {
          if (!scope.isCurrent(token))
            throw new Error("Access read superseded.");
          const response = await trellis.capabilitiesList({ page }).orThrow();
          return { items: response.items, cursor: response.page.nextCursor };
        }),
        traverseAll(async (page) => {
          if (!scope.isCurrent(token))
            throw new Error("Access read superseded.");
          const response = await trellis.rolesList({ page }).orThrow();
          return { items: response.items, cursor: response.page.nextCursor };
        }),
      ]);
      if (!scope.isCurrent(token)) return;
      const failed = results.find((result) => !result.complete);
      if (failed) throw failed.error;
      const access = canPerform(
        authority.authority,
        "principalsEffectiveAccess",
      )
        ? await trellis.principalsEffectiveAccess({ principalId: id }).orThrow()
        : null;
      if (!scope.isCurrent(token)) return;
      held = access
        ? access.capabilities.map(
            (item) => item.definition.identity.capabilityId,
          )
        : results[0].items.map((grant) => grant.capability.capabilityId);
      grants = results[0].items;
      capabilities = results[2].items;
      // A pick given meanwhile, such as by a batch that stopped partway, is
      // no longer waiting to be given. A grant of a version the API has since
      // dropped doesn't count.
      picks = picks.filter(
        (pick) =>
          !grants.some((grant) =>
            capabilities.some(
              (capability) =>
                capability.identity.capabilityId === pick &&
                capability.identity.capabilityId ===
                  grant.capability.capabilityId &&
                capability.identity.identityGeneration ===
                  grant.capability.identityGeneration,
            ),
          ),
      );
      assignments = results[1].items;
      roles = results[3].items;
      chosenRoles = chosenRoles.filter((id) =>
        available.some((role) => role.roleId === id),
      );
    } catch (cause) {
      if (scope.isCurrent(token)) error = projectConsoleError(cause).message;
    } finally {
      if (scope.settle(token)) loading = false;
    }
  }

  function roleTitle(id: string): string {
    return roles.find((role) => role.roleId === id)?.title ?? "Unknown role";
  }

  function capabilityTitle(id: string): string {
    return (
      capabilities.find((item) => item.identity.capabilityId === id)?.title ??
      id
    );
  }

  function label(
    existing: (typeof assignments)[number] | (typeof grants)[number],
  ): string {
    // Look the record up in its own typed list rather than narrowing the union.
    const assignment = assignments.find((item) => item === existing);
    if (assignment) return `the ${roleTitle(assignment.roleId)} role`;
    const grant = grants.find((item) => item === existing);
    return grant
      ? capabilityTitle(grant.capability.capabilityId)
      : "this access";
  }

  let adding = $state(false);
  let picks = $state<string[]>([]);

  async function giveAll(kind: "roles" | "permissions"): Promise<void> {
    const givingRoles = kind === "roles";
    const pending = givingRoles ? [...chosenRoles] : [...picks];
    if (
      loading ||
      busy ||
      uncertain ||
      error ||
      !pending.length ||
      !canPerform(
        authority.authority,
        givingRoles ? "roleAssignmentsAssign" : "capabilityGrantsGrant",
      )
    )
      return;
    const id = principalId;
    const route = scope.key;
    if (
      givingRoles &&
      !window.confirm(
        `Give ${pending.length === 1 ? "this role" : "these roles"}${expiresAt ? " until " + formatDate(new Date(expiresAt).toISOString()) : ""}?\n\n${pending.map(roleTitle).join("\n")}`,
      )
    )
      return;
    busy = true;
    actionError = null;
    try {
      const expiry = expiresAt
        ? { expiresAt: new Date(expiresAt).toISOString() }
        : {};
      for (const pick of pending) {
        if (scope.disposed || scope.key !== route) return;
        if (givingRoles) {
          await trellis
            .roleAssignmentsAssign(
              apis.auth.API.actions["rpc:RoleAssignments.Assign"].input.decode({
                principalId: id,
                roleId: pick,
                expectedRevision: "0",
                idempotencyKey: newId("idempotencyKey"),
                ...expiry,
              }),
            )
            .orThrow();
          if (scope.disposed || scope.key !== route) return;
          chosenRoles = chosenRoles.filter((id) => id !== pick);
          continue;
        }
        await trellis
          .capabilityGrantsGrant(
            apis.auth.API.actions["rpc:CapabilityGrants.Grant"].input.decode({
              principalId: id,
              capabilityId: pick,
              expectedRevision: "0",
              idempotencyKey: newId("idempotencyKey"),
              ...expiry,
            }),
          )
          .orThrow();
        // Given: a retry after a later one fails must not give it again.
        if (scope.disposed || scope.key !== route) return;
        picks = picks.filter((id) => id !== pick);
      }
      if (scope.disposed || scope.key !== route) return;
      if (givingRoles) addingRoles = false;
      else adding = false;
      await load();
    } catch (cause) {
      if (scope.disposed || scope.key !== route) return;
      uncertain = classifyMutationError(cause).kind === "unknown";
      actionError = uncertain
        ? "We couldn't confirm the change. Refresh before trying again."
        : projectConsoleError(cause).message;
      // A refusal means this person's access changed since it was read;
      // show it as it is now.
      if (!uncertain) await load();
    } finally {
      if (!scope.disposed && scope.key === route) busy = false;
    }
  }

  async function revoke(
    existing: (typeof assignments)[number] | (typeof grants)[number],
  ): Promise<void> {
    const assignment = assignments.find((item) => item === existing);
    const grant = grants.find((item) => item === existing);
    if (!assignment && !grant) return;
    const operation = assignment
      ? "roleAssignmentsRevoke"
      : "capabilityGrantsRevoke";
    if (
      loading ||
      busy ||
      uncertain ||
      error ||
      !canPerform(authority.authority, operation)
    )
      return;
    if (!window.confirm(`Remove ${label(existing)}?`)) return;
    const route = scope.key;
    busy = true;
    actionError = null;
    const key = newId("idempotencyKey");
    try {
      if (assignment) {
        await trellis
          .roleAssignmentsRevoke({
            assignmentId: assignment.assignmentId,
            expectedRevision: existing.revision,
            idempotencyKey: key,
          })
          .orThrow();
      } else if (grant) {
        await trellis
          .capabilityGrantsRevoke({
            grantId: grant.grantId,
            expectedRevision: existing.revision,
            idempotencyKey: key,
          })
          .orThrow();
      }
      if (scope.disposed || scope.key !== route) return;
      await load();
    } catch (cause) {
      if (scope.disposed || scope.key !== route) return;
      uncertain = classifyMutationError(cause).kind === "unknown";
      actionError = uncertain
        ? "We couldn't confirm the change. Refresh before trying again."
        : projectConsoleError(cause).message;
      // A refusal means this person's access changed since it was read;
      // show it as it is now.
      if (!uncertain) await load();
    } finally {
      if (!scope.disposed && scope.key === route) busy = false;
    }
  }

  function expired(
    existing: (typeof assignments)[number] | (typeof grants)[number],
  ): boolean {
    return (
      existing.expiresAt !== undefined &&
      Date.parse(existing.expiresAt) <= Date.now()
    );
  }

  // Renews an expired role or permission by updating its saved revision; it
  // then lasts until the "Until" time, or has no end.
  async function renew(
    existing: (typeof assignments)[number] | (typeof grants)[number],
  ): Promise<void> {
    const assignment = assignments.find((item) => item === existing);
    const grant = grants.find((item) => item === existing);
    if (
      loading ||
      busy ||
      uncertain ||
      error ||
      !canPerform(
        authority.authority,
        assignment ? "roleAssignmentsAssign" : "capabilityGrantsGrant",
      ) ||
      !window.confirm(`Renew ${label(existing)}?`)
    )
      return;
    const route = scope.key;
    busy = true;
    actionError = null;
    try {
      const change = {
        principalId,
        expectedRevision: String(existing.revision),
        idempotencyKey: newId("idempotencyKey"),
        ...(expiresAt ? { expiresAt: new Date(expiresAt).toISOString() } : {}),
      };
      if (assignment)
        await trellis
          .roleAssignmentsAssign(
            apis.auth.API.actions["rpc:RoleAssignments.Assign"].input.decode({
              ...change,
              roleId: assignment.roleId,
            }),
          )
          .orThrow();
      else if (grant)
        await trellis
          .capabilityGrantsGrant(
            apis.auth.API.actions["rpc:CapabilityGrants.Grant"].input.decode({
              ...change,
              capabilityId: grant.capability.capabilityId,
            }),
          )
          .orThrow();
      if (scope.disposed || scope.key !== route) return;
      await load();
    } catch (cause) {
      if (scope.disposed || scope.key !== route) return;
      uncertain = classifyMutationError(cause).kind === "unknown";
      actionError = uncertain
        ? "We couldn't confirm the change. Refresh before trying again."
        : projectConsoleError(cause).message;
      if (!uncertain) await load();
    } finally {
      if (!scope.disposed && scope.key === route) busy = false;
    }
  }

  // Another person's access starts over. A renewed authority rereads this
  // one's in place: what is shown and chosen stays.
  $effect(() => {
    void authority.snapshot.generation;
    const targetChanged = scope.setKey(`user-access:${principalId}`);
    untrack(() => {
      if (targetChanged) {
        grants = [];
        held = [];
        assignments = [];
        capabilities = [];
        roles = [];
        chosenRoles = [];
        addingRoles = false;
        picks = [];
        adding = false;
        expiresAt = "";
        uncertain = false;
        actionError = null;
        busy = false;
      }
      void load();
    });
    return () => scope.invalidate();
  });
  onDestroy(() => scope.dispose());
</script>

<Panel>
  <div class="mb-4 flex items-start justify-between gap-3">
    <div>
      <h2 class="text-base font-semibold">Access</h2>
      <p class="text-sm text-base-content/65">
        What this person can do. Apps still ask them before using it.
      </p>
    </div>
    <button
      class="btn btn-ghost btn-sm"
      disabled={loading || busy}
      onclick={async () => {
        await load();
        // Refreshing by hand settles what the last change left on screen.
        if (!error) {
          uncertain = false;
          actionError = null;
        }
      }}>Refresh</button
    >
  </div>
  {#if actionError}<Notice variant={uncertain ? "warning" : "error"}
      >{actionError}</Notice
    >{/if}
  {#if error}<Notice variant="error">{error}</Notice>{/if}
  {#if loading && !roles.length && !capabilities.length}<LoadingState
      label="Loading access"
    />{:else}
    <h3 class="text-sm font-semibold">Roles</h3>
    {#if assignments.length || !addingRoles}
      <ul
        class="mt-2 divide-y divide-base-300 rounded-field border border-base-300"
      >
        {#each assignments as assignment (assignment.assignmentId)}
          <li class="flex items-center justify-between gap-3 px-3 py-2 text-sm">
            <span>
              <span class="font-medium">{roleTitle(assignment.roleId)}</span>
              {#if assignment.expiresAt}<span class="text-base-content/60">
                  · {expired(assignment) ? "ended" : "until"}
                  {formatDate(assignment.expiresAt)}</span
                >{/if}
            </span>
            {#if expired(assignment)}<button
                class="btn btn-ghost btn-xs"
                onclick={() => void renew(assignment)}
                disabled={loading ||
                  busy ||
                  uncertain ||
                  !!error ||
                  !canPerform(authority.authority, "roleAssignmentsAssign")}
                >Renew</button
              >{/if}
            <button
              class="btn btn-ghost btn-xs text-error"
              onclick={() => revoke(assignment)}
              disabled={loading ||
                busy ||
                uncertain ||
                !!error ||
                !canPerform(authority.authority, "roleAssignmentsRevoke")}
              >Remove</button
            >
          </li>
        {:else}
          <li class="px-3 py-2 text-sm text-base-content/60">No roles yet.</li>
        {/each}
      </ul>
    {/if}
    {#if canPerform(authority.authority, "roleAssignmentsAssign")}
      {#if addingRoles}
        <div class="mt-3 space-y-3">
          <RolePicker
            roles={available}
            {capabilities}
            bind:selected={chosenRoles}
            disabled={loading || busy || uncertain || !!error}
          />
          <div class="flex flex-wrap items-center gap-2">
            <button
              type="button"
              class="btn btn-primary btn-sm"
              disabled={loading ||
                !chosenRoles.length ||
                busy ||
                uncertain ||
                !!error}
              onclick={() => void giveAll("roles")}
              >Give {chosenRoles.length || ""}
              {chosenRoles.length === 1 ? "role" : "roles"}</button
            >
            <button
              type="button"
              class="btn btn-ghost btn-sm"
              disabled={busy}
              onclick={() => {
                addingRoles = false;
                chosenRoles = [];
              }}>Cancel</button
            >
          </div>
        </div>
      {:else if available.length}
        <button
          type="button"
          class="btn btn-outline btn-sm mt-2"
          disabled={loading || busy || uncertain || !!error}
          onclick={() => (addingRoles = true)}
          ><Icon name="plus" size={16} />Add roles</button
        >
      {/if}
    {/if}

    <h3 class="mt-6 text-sm font-semibold">Extra permissions</h3>
    <p class="text-xs text-base-content/60">
      One-off permissions outside of roles.
    </p>
    {#if grants.length || !adding}<ul
        class="mt-2 divide-y divide-base-300 rounded-field border border-base-300"
      >
        {#each grants as grant (grant.grantId)}
          {@const meaning = capabilities.find(
            (item) =>
              item.identity.capabilityId === grant.capability.capabilityId,
          )}
          <li class="flex items-center justify-between gap-3 px-3 py-2 text-sm">
            <span>
              <span class="font-medium"
                >{meaning?.title ?? grant.capability.capabilityId}</span
              >
              <span class="text-base-content/60"
                >{meaning
                  ? `· ${capabilityArea(meaning.identity.capabilityId).title}`
                  : ""}{grant.expiresAt
                  ? ` · ${expired(grant) ? "ended" : "until"} ${formatDate(grant.expiresAt)}`
                  : ""}</span
              >
            </span>
            {#if expired(grant)}<button
                class="btn btn-ghost btn-xs"
                onclick={() => void renew(grant)}
                disabled={loading ||
                  busy ||
                  uncertain ||
                  !!error ||
                  !canPerform(authority.authority, "capabilityGrantsGrant")}
                >Renew</button
              >{/if}
            <button
              class="btn btn-ghost btn-xs text-error"
              onclick={() => revoke(grant)}
              disabled={loading ||
                busy ||
                uncertain ||
                !!error ||
                !canPerform(authority.authority, "capabilityGrantsRevoke")}
              >Remove</button
            >
          </li>
        {:else}
          <li class="px-3 py-2 text-sm text-base-content/60">None.</li>
        {/each}
      </ul>
    {/if}
    {#if canPerform(authority.authority, "capabilityGrantsGrant")}
      {#if adding}
        <div class="mt-3 space-y-3">
          <PermissionGroups
            {capabilities}
            {held}
            bind:selected={picks}
            disabled={loading || busy || uncertain || !!error}
          />
          <div class="flex gap-2">
            <button
              class="btn btn-primary btn-sm"
              onclick={() => void giveAll("permissions")}
              disabled={loading ||
                !picks.length ||
                busy ||
                uncertain ||
                !!error}
              >Give {picks.length || ""}
              {picks.length === 1 ? "permission" : "permissions"}</button
            >
            <button
              class="btn btn-ghost btn-sm"
              disabled={busy}
              onclick={() => {
                adding = false;
                picks = [];
              }}>Cancel</button
            >
          </div>
        </div>
      {:else}
        <button
          class="btn btn-outline btn-sm mt-2 w-fit"
          disabled={loading || busy || uncertain || !!error}
          onclick={() => (adding = true)}
          ><Icon name="plus" size={16} />Add permissions</button
        >
      {/if}
    {/if}

    <label class="trellis-field mt-5 max-w-xs"
      ><span class="trellis-field-label">Until (optional)</span><input
        class="input input-sm"
        type="datetime-local"
        bind:value={expiresAt}
        disabled={loading || busy || uncertain || !!error}
      /><span class="trellis-field-help"
        >New and renewed roles and permissions end at this time.</span
      ></label
    >
  {/if}
</Panel>
