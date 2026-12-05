<script lang="ts">
  import { onMount } from "svelte";
  import type { apis } from "$lib/trellis-apis";
  import { getTrellis } from "$lib/trellis";
  import { getConsoleAuthority } from "$lib/console/authority.svelte.ts";
  import { canPerform } from "$lib/console/operations.ts";
  import { RequestScope } from "$lib/console/request_scope.ts";
  import { projectConsoleError } from "$lib/console/display_value.ts";
  import { formatDate } from "$lib/format";
  import ConfirmationModal from "$lib/components/ConfirmationModal.svelte";
  import DataTable from "$lib/components/DataTable.svelte";
  import EmptyState from "$lib/components/EmptyState.svelte";
  import Icon from "$lib/components/Icon.svelte";
  import LoadingState from "$lib/components/LoadingState.svelte";
  import Notice from "$lib/components/Notice.svelte";
  import PageToolbar from "$lib/components/PageToolbar.svelte";
  import StatusBadge from "$lib/components/StatusBadge.svelte";
  import { newId } from "@oatscenter/trellis";

  type Tenant = apis.auth.TenantsListOutput["items"][number];
  const trellis = getTrellis();
  const authority = getConsoleAuthority();
  const scope = new RequestScope("tenants");

  let tenants = $state.raw<Tenant[]>([]);
  let loading = $state(true);
  let busy = $state(false);
  let error = $state<string | null>(null);
  let notice = $state<string | null>(null);
  let editing = $state(false);
  let selected = $state.raw<Tenant | null>(null);
  let tenantId = $state("");
  let title = $state("");
  let description = $state("");
  let confirmationModal: ConfirmationModal | undefined = $state();

  const canManage = $derived(canPerform(authority.authority, "tenantsCreate"));

  async function load(): Promise<void> {
    const token = scope.begin();
    loading = true;
    error = null;
    try {
      const collected: Tenant[] = [];
      let cursor: string | undefined;
      for (let page = 0; page < 50; page += 1) {
        const response = await trellis
          .tenantsList({ page: { limit: 100, ...(cursor ? { cursor } : {}) } })
          .orThrow();
        if (!scope.isCurrent(token)) return;
        collected.push(...response.items);
        const next = response.page?.nextCursor;
        if (!next || next === cursor) break;
        cursor = next;
      }
      tenants = collected;
    } catch (cause) {
      if (scope.isCurrent(token)) error = projectConsoleError(cause).message;
    } finally {
      if (scope.settle(token)) loading = false;
    }
  }

  function startCreate(): void {
    selected = null;
    tenantId = "";
    title = "";
    description = "";
    editing = true;
    error = null;
    notice = null;
  }

  function startEdit(tenant: Tenant): void {
    selected = tenant;
    tenantId = tenant.tenantId;
    title = tenant.title;
    description = tenant.description;
    editing = true;
    error = null;
    notice = null;
  }

  async function save(): Promise<void> {
    if (busy) return;
    busy = true;
    error = null;
    notice = null;
    try {
      if (selected) {
        await trellis
          .tenantsUpdate({
            tenantId: selected.tenantId,
            title: title.trim(),
            description: description.trim(),
            expectedRevision: selected.revision,
            idempotencyKey: newId("idempotencyKey"),
          })
          .orThrow();
        notice = `Updated ${title.trim()}.`;
      } else {
        await trellis
          .tenantsCreate({
            tenantId: tenantId.trim().toLowerCase(),
            title: title.trim(),
            description: description.trim(),
            idempotencyKey: newId("idempotencyKey"),
          })
          .orThrow();
        notice = `Created tenant ${title.trim()}.`;
      }
      editing = false;
      selected = null;
      await load();
    } catch (cause) {
      error = projectConsoleError(cause).message;
    } finally {
      busy = false;
    }
  }

  async function remove(tenant: Tenant): Promise<void> {
    if (busy) return;
    const confirmed = await confirmationModal?.confirm({
      title: "Delete tenant?",
      message:
        "Empty workspace tenants can be deleted. Tenants that still own deployments, APIs, or roles cannot be deleted.",
      confirmLabel: "Delete tenant",
      targetLabel: "Tenant",
      targetName: tenant.title,
      expectedValue: tenant.tenantId,
    });
    if (!confirmed) return;
    busy = true;
    error = null;
    notice = null;
    try {
      await trellis
        .tenantsDelete({
          tenantId: tenant.tenantId,
          expectedRevision: tenant.revision,
          idempotencyKey: newId("idempotencyKey"),
        })
        .orThrow();
      notice = `Deleted tenant ${tenant.title}.`;
      if (selected?.tenantId === tenant.tenantId) {
        editing = false;
        selected = null;
      }
      await load();
    } catch (cause) {
      error = projectConsoleError(cause).message;
    } finally {
      busy = false;
    }
  }

  onMount(() => {
    void load();
    return () => scope.dispose();
  });
</script>

<section class="space-y-5">
  <PageToolbar
    title="Tenants"
    description="Workspaces that organize services, APIs, resources, and roles. The built-in System tenant holds Trellis control-plane services."
  >
    {#snippet actions()}
      {#if canManage}
        <button
          type="button"
          class="btn btn-primary"
          disabled={busy}
          onclick={startCreate}><Icon name="plus" size={18} />New tenant</button
        >
      {/if}
    {/snippet}
  </PageToolbar>

  {#if error}<Notice variant="error">{error}</Notice>{/if}
  {#if notice}<Notice variant="success">{notice}</Notice>{/if}

  <div
    class={[
      "grid gap-4",
      editing && "xl:grid-cols-[minmax(0,2fr)_minmax(0,3fr)]",
    ]}
  >
    <div class="trellis-section min-w-0">
      {#if loading}
        <LoadingState label="Loading tenants" />
      {:else if tenants.length === 0}
        <EmptyState
          class="m-4"
          title="No tenants"
          description="Create a workspace tenant to organize your services."
        />
      {:else}
        <DataTable>
          <thead>
            <tr>
              <th class="trellis-primary">Tenant</th>
              <th>Kind</th>
              <th class="hidden sm:table-cell">Updated</th>
              <th><span class="sr-only">Actions</span></th>
            </tr>
          </thead>
          <tbody>
            {#each tenants as tenant (tenant.tenantId)}
              <tr
                class={selected?.tenantId === tenant.tenantId && editing
                  ? "bg-primary/10"
                  : ""}
              >
                <td class="trellis-primary">
                  <span class="block font-medium">{tenant.title}</span>
                  <span class="block font-mono text-xs text-base-content/60"
                    >{tenant.tenantId}</span
                  >
                  {#if tenant.description}
                    <span class="block text-xs text-base-content/65"
                      >{tenant.description}</span
                    >
                  {/if}
                </td>
                <td>
                  <StatusBadge
                    compact
                    label={tenant.kind === "system" ? "System" : "Workspace"}
                    status={tenant.kind === "system" ? "offline" : "healthy"}
                  />
                </td>
                <td
                  class="hidden whitespace-nowrap text-sm text-base-content/65 sm:table-cell"
                >
                  {formatDate(tenant.updatedAt)}
                </td>
                <td class="text-right">
                  {#if canManage && tenant.kind !== "system"}
                    <div class="flex justify-end gap-1">
                      <button
                        type="button"
                        class="btn btn-ghost btn-sm"
                        disabled={busy}
                        onclick={() => startEdit(tenant)}>Edit</button
                      >
                      {#if tenant.tenantId !== "default"}
                        <button
                          type="button"
                          class="btn btn-ghost btn-sm text-error"
                          disabled={busy}
                          onclick={() => void remove(tenant)}>Delete</button
                        >
                      {/if}
                    </div>
                  {:else}
                    <span class="text-xs text-base-content/50">Built-in</span>
                  {/if}
                </td>
              </tr>
            {/each}
          </tbody>
        </DataTable>
      {/if}
    </div>

    {#if editing}
      <form
        class="trellis-section trellis-form p-5"
        onsubmit={(event) => {
          event.preventDefault();
          void save();
        }}
      >
        <div class="flex items-center justify-between gap-2">
          <h2 class="text-base font-semibold">
            {selected ? `Edit ${selected.title}` : "New workspace tenant"}
          </h2>
          <button
            type="button"
            class="btn btn-ghost btn-sm"
            onclick={() => {
              editing = false;
              selected = null;
            }}>Cancel</button
          >
        </div>

        <label class="trellis-field">
          <span class="trellis-field-label">Tenant ID</span>
          <input
            class="input w-full font-mono"
            bind:value={tenantId}
            disabled={selected !== null || busy}
            placeholder="krishi"
            required
          />
          <span class="trellis-field-help"
            >Lowercase letters, digits, hyphens, or underscores. Cannot be
            changed after creation.</span
          >
        </label>

        <label class="trellis-field">
          <span class="trellis-field-label">Display name</span>
          <input
            class="input w-full"
            bind:value={title}
            disabled={busy}
            placeholder="Krishi"
            required
          />
        </label>

        <label class="trellis-field">
          <span class="trellis-field-label">Description</span>
          <textarea
            class="textarea w-full"
            rows="2"
            bind:value={description}
            disabled={busy}
            placeholder="What services and apps belong to this workspace"
          ></textarea>
        </label>

        <div class="trellis-action-row">
          <button
            type="submit"
            class="btn btn-primary"
            disabled={busy || !title.trim() || (!selected && !tenantId.trim())}
            >{busy
              ? "Saving…"
              : selected
                ? "Save tenant"
                : "Create tenant"}</button
          >
        </div>
      </form>
    {/if}
  </div>
</section>
<ConfirmationModal bind:this={confirmationModal} />
