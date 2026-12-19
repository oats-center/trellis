<script lang="ts">
  import RolePicker from "./RolePicker.svelte";
  import { onMount } from "svelte";
  import { newId } from "@oatscenter/trellis";
  import type { apis } from "$lib/trellis-apis";
  import { getTrellis } from "$lib/trellis";
  import { getConsoleAuthority } from "$lib/console/authority.svelte.ts";
  import { canPerform } from "$lib/console/operations.ts";
  import { traverseAll } from "$lib/console/paging.ts";
  import { projectConsoleError } from "$lib/console/display_value.ts";
  import { isUncertainError } from "$lib/console/mutation.ts";
  import { apiLabel } from "$lib/console/plain_labels.ts";
  import {
    describeApi,
    installedApis,
    type Declaration,
  } from "$lib/console/http.ts";
  import { resolve } from "$app/paths";
  import { formatDate } from "$lib/format.ts";
  import LoadingState from "./LoadingState.svelte";
  import CopyButton from "./CopyButton.svelte";
  import Pager from "./Pager.svelte";
  import EmptyState from "./EmptyState.svelte";
  import Notice from "./Notice.svelte";
  import StatusBadge from "./StatusBadge.svelte";
  import ActionMenu from "./ActionMenu.svelte";
  import Icon from "./Icon.svelte";

  type Account = apis.auth.ServiceAccountsListOutput["accounts"][number];
  type List = apis.auth.HttpKeysListOutput;
  type Key = List["keys"][number];
  type Approval = apis.auth.HttpKeysScopeOutput["capabilities"][number];
  let {
    account,
    keysLocked = $bindable(false),
  }: { account?: Account; keysLocked?: boolean } = $props();
  const client = getTrellis();
  const auth = getConsoleAuthority();
  const can = (operation: string) => canPerform(auth.authority, operation);
  const owner = $derived(account?.accountId);
  let list = $state.raw<List>();
  let history = $state<List["next"][]>([]);
  let cursor = $state<List["next"]>();
  let loading = $state(true);
  let busy = $state(false);
  let error = $state("");
  let secret = $state("");
  let editing = $state(false);
  let existing = $state.raw<Key>();
  let name = $state("");
  let rights = $state.raw<readonly Approval[]>([]);
  let choices = $state.raw<Awaited<ReturnType<typeof installedApis>>>([]);
  let apiId = $state("");
  let generation = $state("");
  let declaration = $state.raw<Declaration>();
  let grants = $state<string[]>([]);
  const selected = $derived(choices.find((a) => a.apiId === apiId));
  const manual = $derived(!can("httpApisList"));
  const actions = $derived.by(() => {
    const labels = new Map<string, string[]>();
    if (declaration) {
      for (const item of [...declaration.routes, ...declaration.hooks]) {
        const label =
          "path" in item
            ? item.method + " " + item.path
            : "Subscribe to " + item.name;
        for (const id of item.permissions) {
          const entries = labels.get(id) ?? [];
          entries.push(label);
          labels.set(id, entries);
        }
      }
    }
    return labels;
  });
  const availableRoles = $derived(
    declaration ? rights.filter((r) => actions.has(r.capabilityId)) : rights,
  );
  async function load() {
    loading = true;
    try {
      list = await client
        .httpKeysList({ serviceAccountId: owner, after: cursor })
        .orThrow();
    } catch (e) {
      list = undefined;
      error = projectConsoleError(e).message;
    } finally {
      loading = false;
    }
  }
  onMount(() => {
    void load();
  });
  async function open(item?: Key) {
    busy = true;
    error = "";
    try {
      const [scope, apis] = await Promise.all([
        traverseAll(async ({ cursor }) => {
          const page = await client
            .httpKeysScope({ serviceAccountId: owner, after: cursor })
            .orThrow();
          return { items: page.capabilities, cursor: page.next };
        }),
        item || manual ? [] : installedApis(client),
      ]);
      if (!scope.complete) throw scope.error;
      existing = item;
      choices = apis;
      rights = scope.items;
      grants = rights
        .filter((a) =>
          item?.approvals.some(
            (old) =>
              old.capabilityId === a.capabilityId &&
              old.consentRevision === a.consentRevision &&
              old.identityGeneration === a.identityGeneration,
          ),
        )
        .map((a) => a.capabilityId);
      name = "";
      apiId = "";
      generation = "";
      declaration = undefined;
      editing = true;
    } catch {
      error = "Couldn’t load key access or APIs. Try opening the form again.";
    } finally {
      busy = false;
    }
  }
  async function choose(id: string) {
    apiId = id;
    grants = [];
    declaration = undefined;
    error = "";
    if (!selected) return;
    busy = true;
    try {
      declaration = await describeApi(client, selected);
    } catch {
      error = "Couldn’t read this API’s routes. Select the API again to retry.";
      apiId = "";
    } finally {
      busy = false;
    }
  }
  async function change(
    action: () => Promise<apis.auth.HttpKeysIssueOutput>,
    question?: string,
  ) {
    if (busy || loading || (question && !confirm(question))) return;
    busy = true;
    keysLocked = true;
    error = "";
    try {
      const result = await action();
      secret = result.secret ?? "";

      editing = false;
    } catch (e) {
      error = isUncertainError(e)
        ? "The result is unknown. Check the list before trying again."
        : projectConsoleError(e).message;
      if (isUncertainError(e)) editing = false;
    } finally {
      await load();
      keysLocked = !!secret;
      busy = false;
    }
  }
  function save() {
    const key = existing;
    const input = {
      apis: key?.apis ?? [
        { apiId, generation: selected?.generation ?? BigInt(generation) },
      ],
      approvals: availableRoles.filter((p) => grants.includes(p.capabilityId)),
      serviceAccountId: owner,
      idempotencyKey: newId("idempotencyKey"),
    };
    void change(() =>
      key
        ? client
            .httpKeysReapprove({
              ...input,
              keyId: key.keyId,
              expectedRevision: key.revision,
            })
            .orThrow()
        : client.httpKeysIssue({ ...input, name: name.trim() }).orThrow(),
    );
  }
</script>

{#if error}<Notice variant="error" class="mb-4">{error}</Notice>{/if}
{#if secret}
  <div class="trellis-section max-w-2xl space-y-4 p-5" role="status">
    <h2 class="font-semibold">Save this key now</h2>
    <p class="text-sm">
      This is the only time you can copy it. Store it in your secret manager.
    </p>
    <div class="flex items-center gap-2">
      <code class="break-all">{secret}</code><CopyButton
        value={secret}
        label="Copy secret"
      />
    </div>
    <p class="text-sm">
      Send it as <code>Authorization: Bearer &lt;key&gt;</code>.
    </p>
    <button
      class="btn btn-primary"
      onclick={() => {
        secret = "";
        keysLocked = false;
      }}>I’ve saved it</button
    >
  </div>
{:else if editing}
  <form
    class="trellis-section max-w-2xl p-5"
    onsubmit={(e) => {
      e.preventDefault();
      save();
    }}
  >
    <fieldset class="min-w-0 space-y-5" disabled={busy}>
      <h2 class="text-lg font-semibold break-words">
        {existing
          ? "Review access for " + existing.name
          : "New key for " + (account?.name ?? "my account")}
      </h2>
      {#if existing}
        <p>{existing.apis.map((a) => apiLabel(a.apiId)).join(", ")}</p>
        {#if existing.approvals.some((old) => !rights.some((r) => r.capabilityId === old.capabilityId && r.consentRevision === old.consentRevision && r.identityGeneration === old.identityGeneration))}
          <Notice variant="warning"
            >Some previously approved access changed. Review the selected roles
            before saving.</Notice
          >
        {/if}
      {:else if !manual && !choices.length}
        <p>
          No HTTP APIs are installed. <a
            class="font-medium underline"
            href={resolve("/console/admin/http")}>Set up an HTTP API</a
          > first.
        </p>
      {:else}
        <label class="trellis-field"
          ><span class="trellis-field-label">Key name</span><input
            class="input w-full"
            maxlength="256"
            required
            placeholder="Nightly order sync"
            bind:value={name}
          /></label
        >
        {#if manual}
          <p class="text-sm">
            Ask the API publisher for the API ID and installation generation.
          </p>
          <label class="trellis-field"
            >HTTP API ID<input
              class="input w-full"
              required
              bind:value={apiId}
              oninput={() => (grants = [])}
            /></label
          >
          <label class="trellis-field"
            >Installation generation<input
              class="input"
              required
              pattern="[1-9][0-9]*"
              bind:value={generation}
              oninput={() => (grants = [])}
            /></label
          >
        {:else}
          <label class="trellis-field"
            ><span class="trellis-field-label">HTTP API</span>
            <select
              class="select w-full"
              value={apiId}
              required
              onchange={(e) => void choose(e.currentTarget.value)}
            >
              <option value="">Choose an API</option>
              {#each choices as api (api.apiId)}
                <option value={api.apiId}>{api.label}</option>
              {/each}
            </select>
          </label>
          {#if selected?.showIdentity}<code
              class="block break-all text-xs text-base-content/75"
              >{selected.apiId}</code
            >{/if}
          {#if selected && !selected.mounts.some((m) => m.enabled)}<Notice
              variant="warning">Publish a path before using this key.</Notice
            >{/if}
        {/if}
      {/if}
      {#if busy}<LoadingState label="Loading API access" />
      {:else if declaration || existing || (manual && apiId && generation)}
        <div class="space-y-3">
          <h3 class="font-semibold">Key roles</h3>
          {#if !availableRoles.length}
            <p class="text-sm">
              {actions.size
                ? "Assign the account a role that can use this API first."
                : "No additional access is available."}
            </p>
          {:else}
            <RolePicker
              keyRoles={availableRoles}
              routes={actions}
              bind:selected={grants}
            />
          {/if}
          {#if selected?.mounts.some((m) => m.enabled && m.revision !== selected?.revision)}
            <Notice variant="warning"
              >These choices reflect the latest IDL. Paths on an older revision
              may expose different routes.</Notice
            >
          {/if}
          {#if grants.length > 200}<Notice variant="warning"
              >Select at most 200 entries per key.</Notice
            >{/if}
          {#if !grants.length}<p class="text-sm text-base-content/70">
              Leave everything unchecked to allow only public actions.
            </p>{/if}
        </div>
      {/if}
      <div class="flex gap-2">
        <button
          class="btn btn-primary"
          disabled={grants.length > 200 ||
            (!existing && (!name.trim() || (!manual && !declaration)))}
          >{existing ? "Reapprove" : "Issue key"}</button
        >
        <button
          class="btn btn-ghost"
          type="button"
          onclick={() => {
            editing = false;
            error = "";
          }}>Cancel</button
        >
      </div>
    </fieldset>
  </form>
{:else}
  <div class="mb-3 flex flex-wrap items-center justify-between gap-2">
    <h2 class="font-semibold">{account ? "API keys" : "Your keys"}</h2>
    <div class="flex items-center gap-2">
      <button
        class="btn btn-ghost btn-square btn-sm"
        aria-label="Refresh keys"
        disabled={loading || busy}
        onclick={() => {
          error = "";
          void load();
        }}><Icon name="refresh" size={16} /></button
      >
      {#if can("httpKeysIssue") && can("httpKeysScope")}
        <button
          class="btn btn-primary"
          disabled={loading || busy || account?.enabled === false}
          onclick={() => void open()}
          ><Icon name="plus" size={16} />New key</button
        >
      {/if}
    </div>
  </div>
  {#if loading}<LoadingState label="Loading API keys" />
  {:else if list?.keys.length}
    <div class="trellis-section divide-y divide-base-300">
      {#each list.keys as item (item.keyId)}
        {@const args = {
          serviceAccountId: owner,
          keyId: item.keyId,
          expectedRevision: item.revision,
        }}
        {@const expired =
          item.expiresAt && Date.parse(item.expiresAt) <= Date.now()}
        <div class="flex items-start gap-2 p-4">
          <details class="min-w-0 flex-1">
            <summary class="cursor-pointer break-words font-medium"
              >{item.name}<span
                class="ml-3 text-sm font-normal text-base-content/70"
                >{item.apis.map((a) => apiLabel(a.apiId)).join(", ")}</span
              ></summary
            >
            <div class="mt-3 space-y-2 text-sm">
              {#each item.apis as api (api.apiId)}<code class="block break-all"
                  >{api.apiId}</code
                >{/each}
              {#each item.approvals as approval (approval.capabilityId)}<p>
                  {approval.grants}
                </p>{/each}
              <p>
                Last used {item.lastUsedAt ? formatDate(item.lastUsedAt) : "—"}
              </p>
              {#if item.expiresAt}<p>
                  Expires {formatDate(item.expiresAt)}
                </p>{/if}
              <p>
                Key ID <code class="break-all">{item.keyId}</code><CopyButton
                  value={item.keyId}
                />
              </p>
              {#if item.subscriptions.length}<p>
                  These subscriptions continue after revocation.
                </p>
                {#each item.subscriptions as id (id)}<code class="break-all"
                    >{id}</code
                  ><CopyButton value={id} />{/each}
              {/if}
            </div>
          </details>
          <StatusBadge
            label={item.revoked
              ? "Revoked"
              : expired
                ? "Expired"
                : item.pendingImport
                  ? "Needs reapproval"
                  : "Active"}
            status={item.revoked || expired
              ? "offline"
              : item.pendingImport
                ? "degraded"
                : "healthy"}
          />
          {#if !item.revoked && !expired}
            <ActionMenu ariaLabel={"Actions for " + item.name}>
              {#if can("httpKeysReapprove") && can("httpKeysScope")}<li>
                  <button disabled={busy} onclick={() => void open(item)}
                    >Review access</button
                  >
                </li>{/if}
              {#if can("httpKeysRotate")}<li>
                  <button
                    disabled={busy}
                    onclick={() =>
                      void change(
                        () =>
                          client
                            .httpKeysRotate({
                              ...args,
                              overlapSeconds: 0,
                              idempotencyKey: newId("idempotencyKey"),
                            })
                            .orThrow(),
                        "Replace " + item.name + " immediately?",
                      )}>Rotate key</button
                  >
                </li>{/if}
              {#if can("httpKeysRevoke")}<li>
                  <button
                    class="text-error"
                    disabled={busy}
                    onclick={() =>
                      void change(
                        () =>
                          client
                            .httpKeysRevoke({
                              ...args,
                              idempotencyKey: newId("idempotencyKey"),
                            })
                            .orThrow(),
                        "Revoke " +
                          item.name +
                          "? Existing webhook subscriptions will continue.",
                      )}>Revoke key</button
                  >
                </li>{/if}
            </ActionMenu>
          {/if}
        </div>
      {/each}
      {#if history.length || list.next}<Pager
          summary={"Showing " + list.keys.length + " keys"}
          canPrevious={!!history.length}
          canNext={!!list.next}
          {busy}
          onPrevious={() => {
            cursor = history.pop();
            void load();
          }}
          onNext={() => {
            history.push(cursor);
            cursor = list?.next;
            void load();
          }}
        />{/if}
    </div>
  {:else if list}<EmptyState
      title="No API keys yet"
      description="Issue a key to let a client call an HTTP API on behalf of this account."
    />{/if}
{/if}
