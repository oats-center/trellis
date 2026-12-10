<script lang="ts">
  import { onMount } from "svelte";
  import type { apis } from "$lib/trellis-apis";
  import { getTrellis } from "$lib/trellis";
  import { getConsoleAuthority } from "$lib/console/authority.svelte.ts";
  import { getTenantController } from "$lib/console/tenant.svelte.ts";
  import {
    BYTE_QUOTA_UNITS,
    decomposeByteQuota,
    parseByteQuota,
    parseCountQuota,
    type ByteQuotaUnit,
  } from "$lib/console/tenant.ts";
  import { traverseAll } from "$lib/console/paging.ts";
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
  type TenantQuotasInput = NonNullable<apis.auth.TenantsUpdateInput["quotas"]>;
  const trellis = getTrellis();
  const authority = getConsoleAuthority();
  const tenantController = getTenantController();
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
  let maxStorageValue = $state("");
  let maxStorageUnit = $state<ByteQuotaUnit>("MiB");
  let maxMemoryValue = $state("");
  let maxMemoryUnit = $state<ByteQuotaUnit>("MiB");
  let maxConnections = $state("");
  let maxStreams = $state("");
  let maxConsumers = $state("");
  let confirmationModal: ConfirmationModal | undefined = $state();

  const canManage = $derived(canPerform(authority.authority, "tenantsCreate"));
  const hasAnyQuota = $derived(
    Boolean(
      maxStorageValue.trim() ||
      maxMemoryValue.trim() ||
      maxConnections.trim() ||
      maxStreams.trim() ||
      maxConsumers.trim(),
    ),
  );

  function formatBytes(bytes: bigint | number): string {
    const raw = typeof bytes === "bigint" ? Number(bytes) : bytes;
    if (!Number.isFinite(raw) || raw <= 0) return "0 B";
    const units = ["B", "KiB", "MiB", "GiB", "TiB"];
    let value = raw;
    let idx = 0;
    while (value >= 1024 && idx < units.length - 1) {
      value /= 1024;
      idx += 1;
    }
    return `${value >= 100 || idx === 0 ? Math.round(value) : value.toFixed(1)} ${units[idx]}`;
  }

  function buildQuotas():
    { ok: true; quotas: TenantQuotasInput } | { ok: false; error: string } {
    const storage = parseByteQuota(
      maxStorageValue,
      maxStorageUnit,
      "Max storage",
    );
    if (!storage.ok) return storage;
    const memory = parseByteQuota(maxMemoryValue, maxMemoryUnit, "Max memory");
    if (!memory.ok) return memory;
    const connections = parseCountQuota(maxConnections, "Max connections");
    if (!connections.ok) return connections;
    const streams = parseCountQuota(maxStreams, "Max streams");
    if (!streams.ok) return streams;
    const consumers = parseCountQuota(maxConsumers, "Max consumers");
    if (!consumers.ok) return consumers;
    return {
      ok: true,
      quotas: {
        ...(storage.value !== undefined
          ? { maxStorageBytes: storage.value }
          : {}),
        ...(memory.value !== undefined ? { maxMemoryBytes: memory.value } : {}),
        ...(connections.value !== undefined
          ? { maxConnections: connections.value }
          : {}),
        ...(streams.value !== undefined ? { maxStreams: streams.value } : {}),
        ...(consumers.value !== undefined
          ? { maxConsumers: consumers.value }
          : {}),
      },
    };
  }

  function clearQuotas(): void {
    maxStorageValue = "";
    maxMemoryValue = "";
    maxConnections = "";
    maxStreams = "";
    maxConsumers = "";
  }

  async function load(): Promise<void> {
    const token = scope.begin();
    loading = true;
    error = null;
    try {
      const traversed = await traverseAll(async (page) => {
        const response = await trellis.tenantsList({ page }).orThrow();
        return {
          items: response.items,
          cursor: response.page?.nextCursor,
        };
      });
      if (!scope.isCurrent(token)) return;
      if (!traversed.complete && traversed.error) {
        error = projectConsoleError(traversed.error).message;
      }
      tenants = [...traversed.items];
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
    maxStorageValue = "";
    maxStorageUnit = "MiB";
    maxMemoryValue = "";
    maxMemoryUnit = "MiB";
    maxConnections = "";
    maxStreams = "";
    maxConsumers = "";
    editing = true;
    error = null;
    notice = null;
  }

  function startEdit(tenant: Tenant): void {
    selected = tenant;
    tenantId = tenant.tenantId;
    title = tenant.title;
    description = tenant.description;
    const storage = decomposeByteQuota(tenant.quotas?.maxStorageBytes);
    maxStorageValue = storage.value;
    maxStorageUnit = storage.unit;
    const memory = decomposeByteQuota(tenant.quotas?.maxMemoryBytes);
    maxMemoryValue = memory.value;
    maxMemoryUnit = memory.unit;
    maxConnections =
      tenant.quotas?.maxConnections !== undefined
        ? String(tenant.quotas.maxConnections)
        : "";
    maxStreams =
      tenant.quotas?.maxStreams !== undefined
        ? String(tenant.quotas.maxStreams)
        : "";
    maxConsumers =
      tenant.quotas?.maxConsumers !== undefined
        ? String(tenant.quotas.maxConsumers)
        : "";
    editing = true;
    error = null;
    notice = null;
  }

  async function save(): Promise<void> {
    if (busy) return;
    const built = buildQuotas();
    if (!built.ok) {
      error = built.error;
      return;
    }
    busy = true;
    error = null;
    notice = null;
    try {
      const { quotas } = built;
      if (selected) {
        // Always include `quotas` on update (even `{}`) so clearing fields
        // resets quotas back to default/unlimited.
        await trellis
          .tenantsUpdate({
            tenantId: selected.tenantId,
            title: title.trim(),
            description: description.trim(),
            quotas,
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
            ...(Object.keys(quotas).length > 0 ? { quotas } : {}),
            idempotencyKey: newId("idempotencyKey"),
          })
          .orThrow();
        notice = `Created tenant ${title.trim()}.`;
      }
      editing = false;
      selected = null;
      await load();
      void tenantController.refresh(trellis);
    } catch (cause) {
      error = projectConsoleError(cause).message;
    } finally {
      busy = false;
    }
  }

  async function toggleState(tenant: Tenant): Promise<void> {
    if (busy) return;
    const disabling = tenant.state !== "disabled";
    if (disabling) {
      const confirmed = await confirmationModal?.confirm({
        title: "Disable tenant?",
        message:
          "Disabling stops this workspace and blocks new connections until re-enabled.",
        confirmLabel: "Disable tenant",
        targetLabel: "Tenant",
        targetName: tenant.title,
        expectedValue: tenant.tenantId,
      });
      if (!confirmed) return;
    }
    busy = true;
    error = null;
    notice = null;
    try {
      if (disabling) {
        await trellis
          .tenantsDisable({
            tenantId: tenant.tenantId,
            expectedRevision: tenant.revision,
            idempotencyKey: newId("idempotencyKey"),
          })
          .orThrow();
        notice = `Disabled ${tenant.title}.`;
      } else {
        await trellis
          .tenantsEnable({
            tenantId: tenant.tenantId,
            expectedRevision: tenant.revision,
            idempotencyKey: newId("idempotencyKey"),
          })
          .orThrow();
        notice = `Enabled ${tenant.title}.`;
      }
      await load();
      void tenantController.refresh(trellis);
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
      void tenantController.refresh(trellis);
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
    description="Isolated workspaces running independent services, APIs, resources, and roles on this installation."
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
          description="Create a workspace tenant to isolate an environment."
        />
      {:else}
        <DataTable>
          <thead>
            <tr>
              <th class="trellis-primary">Tenant</th>
              <th>State</th>
              <th class="hidden md:table-cell">Usage</th>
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
                    label={tenant.kind === "system"
                      ? "System"
                      : tenant.state === "disabled"
                        ? "Disabled"
                        : "Active"}
                    status={tenant.kind === "system"
                      ? "offline"
                      : tenant.state === "disabled"
                        ? "degraded"
                        : "healthy"}
                  />
                </td>
                <td class="hidden text-xs text-base-content/70 md:table-cell">
                  {#if tenant.counts}
                    <div>
                      {String(tenant.counts.deployments)} services · {String(
                        tenant.counts.apis,
                      )} APIs · {String(tenant.counts.roles)} roles
                    </div>
                  {/if}
                  {#if tenant.usage}
                    <div class="text-base-content/60">
                      {formatBytes(
                        Number(tenant.usage.storageBytes),
                      )}{#if tenant.quotas?.maxStorageBytes}
                        / {formatBytes(
                          Number(tenant.quotas.maxStorageBytes),
                        )}{/if}
                      · {String(tenant.usage.streams)} streams · {String(
                        tenant.usage.connections,
                      )} conn
                    </div>
                  {:else if !tenant.counts}
                    <span class="text-base-content/45">—</span>
                  {/if}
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
                          class="btn btn-ghost btn-sm"
                          disabled={busy}
                          onclick={() => void toggleState(tenant)}
                          >{tenant.state === "disabled"
                            ? "Enable"
                            : "Disable"}</button
                        >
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
            placeholder="krishi-dev"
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
            placeholder="Krishi Dev"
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

        <fieldset class="space-y-3 rounded-box border border-base-300 p-3.5">
          <div class="flex items-center justify-between gap-2">
            <legend
              class="px-1 text-xs font-semibold uppercase tracking-wide text-base-content/65"
              >Quotas (optional)</legend
            >
            {#if hasAnyQuota}
              <button
                type="button"
                class="btn btn-ghost btn-xs"
                disabled={busy}
                onclick={clearQuotas}>Clear all</button
              >
            {/if}
          </div>
          <div class="grid gap-3 sm:grid-cols-2">
            <label class="trellis-field">
              <span class="trellis-field-label">Max storage</span>
              <div class="join w-full">
                <input
                  type="text"
                  inputmode="numeric"
                  pattern="[0-9]*"
                  aria-label="Max storage"
                  class="input input-sm join-item w-full font-mono"
                  bind:value={maxStorageValue}
                  disabled={busy}
                  placeholder="Unlimited"
                />
                <select
                  class="select select-sm join-item w-22"
                  aria-label="Max storage unit"
                  bind:value={maxStorageUnit}
                  disabled={busy}
                >
                  {#each BYTE_QUOTA_UNITS as unit (unit.id)}
                    <option value={unit.id}>{unit.label}</option>
                  {/each}
                </select>
              </div>
            </label>
            <label class="trellis-field">
              <span class="trellis-field-label">Max memory</span>
              <div class="join w-full">
                <input
                  type="text"
                  inputmode="numeric"
                  pattern="[0-9]*"
                  aria-label="Max memory"
                  class="input input-sm join-item w-full font-mono"
                  bind:value={maxMemoryValue}
                  disabled={busy}
                  placeholder="Unlimited"
                />
                <select
                  class="select select-sm join-item w-22"
                  aria-label="Max memory unit"
                  bind:value={maxMemoryUnit}
                  disabled={busy}
                >
                  {#each BYTE_QUOTA_UNITS as unit (unit.id)}
                    <option value={unit.id}>{unit.label}</option>
                  {/each}
                </select>
              </div>
            </label>
            <label class="trellis-field">
              <span class="trellis-field-label">Max connections</span>
              <input
                type="text"
                inputmode="numeric"
                pattern="[0-9]*"
                class="input input-sm w-full font-mono"
                bind:value={maxConnections}
                disabled={busy}
                placeholder="Unlimited"
              />
            </label>
            <label class="trellis-field">
              <span class="trellis-field-label">Max streams</span>
              <input
                type="text"
                inputmode="numeric"
                pattern="[0-9]*"
                class="input input-sm w-full font-mono"
                bind:value={maxStreams}
                disabled={busy}
                placeholder="Unlimited"
              />
            </label>
            <label class="trellis-field">
              <span class="trellis-field-label">Max consumers</span>
              <input
                type="text"
                inputmode="numeric"
                pattern="[0-9]*"
                class="input input-sm w-full font-mono"
                bind:value={maxConsumers}
                disabled={busy}
                placeholder="Unlimited"
              />
            </label>
          </div>
          <p class="text-xs text-base-content/60">
            Leave a field blank to use the default unlimited cap.
          </p>
        </fieldset>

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
