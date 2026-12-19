<script lang="ts">
  import { onMount } from "svelte";
  import { newId } from "@oatscenter/trellis";
  import type { apis } from "$lib/trellis-apis";
  import { getTrellis } from "$lib/trellis";
  import { getConsoleAuthority } from "$lib/console/authority.svelte.ts";
  import { canPerform } from "$lib/console/operations.ts";
  import { projectConsoleError } from "$lib/console/display_value.ts";
  import { isUncertainError } from "$lib/console/mutation.ts";
  import PageToolbar from "$lib/components/PageToolbar.svelte";
  import Notice from "$lib/components/Notice.svelte";
  import LoadingState from "$lib/components/LoadingState.svelte";
  import CopyButton from "$lib/components/CopyButton.svelte";
  import EmptyState from "$lib/components/EmptyState.svelte";
  import Icon from "$lib/components/Icon.svelte";
  import DataTable from "$lib/components/DataTable.svelte";
  import Pager from "$lib/components/Pager.svelte";
  import StatusBadge from "$lib/components/StatusBadge.svelte";
  import ActionMenu from "$lib/components/ActionMenu.svelte";
  import UserAccess from "$lib/components/UserAccess.svelte";
  import ApiKeys from "$lib/components/ApiKeys.svelte";
  import UpgradeReview from "./UpgradeReview.svelte";

  type List = apis.auth.ServiceAccountsListOutput;
  type Account = List["accounts"][number];
  const client = getTrellis();
  const auth = getConsoleAuthority();
  const can = (operation: string) => canPerform(auth.authority, operation);
  let rows = $state.raw<List>();
  let cursor = $state<List["next"]>();
  let history = $state<List["next"][]>([]);
  let active = $state.raw<Account>();
  let creating = $state(false);
  let name = $state("");
  let busy = $state(false);
  let loading = $state(true);
  let error = $state("");
  let keys = $state(false);
  let keysLocked = $state(false);

  async function load() {
    loading = true;
    error = "";
    try {
      rows = await client.serviceAccountsList({ after: cursor }).orThrow();
    } catch (e) {
      rows = undefined;
      error = projectConsoleError(e).message;
    } finally {
      loading = false;
    }
  }
  onMount(() => {
    void load();
  });
  async function save(account?: Account) {
    if (
      busy ||
      (account &&
        !confirm(
          (account.enabled ? "Disable " : "Enable ") +
            account.name +
            (account.enabled
              ? "? Its keys will stop working."
              : "? Its active keys will work again."),
        ))
    )
      return;
    busy = true;
    error = "";
    try {
      const idempotencyKey = newId("idempotencyKey");
      const result = account
        ? await client
            .serviceAccountsSetEnabled({
              accountId: account.accountId,
              expectedRevision: account.revision,
              enabled: !account.enabled,
              idempotencyKey,
            })
            .orThrow()
        : await client
            .serviceAccountsCreate({ name: name.trim(), idempotencyKey })
            .orThrow();
      if (active || !account) active = result;
      else await load();
      creating = false;
      name = "";
      keys = false;
    } catch (e) {
      error = isUncertainError(e)
        ? "The result is unknown. Refresh the account list before trying again."
        : projectConsoleError(e).message;
    } finally {
      busy = false;
    }
  }
</script>

{#snippet status(account: Account)}
  <StatusBadge
    label={account.enabled ? "Enabled" : "Disabled"}
    status={account.enabled ? "healthy" : "offline"}
  />
{/snippet}
{#snippet toggle(account: Account)}
  {#if can("serviceAccountsSetEnabled")}
    <ActionMenu ariaLabel={"Actions for " + account.name}>
      <li>
        <button
          class:text-error={account.enabled}
          disabled={busy || keysLocked}
          onclick={() => void save(account)}
          >{account.enabled ? "Disable" : "Enable"} account</button
        >
      </li>
    </ActionMenu>
  {/if}
{/snippet}
{#if active || creating}
  <button
    class="btn btn-ghost btn-sm mb-3 -ml-2"
    disabled={busy || keysLocked}
    onclick={() => {
      active = undefined;
      creating = false;
      name = "";
      void load();
    }}
    ><Icon name="chevronRight" class="rotate-180" size={16} />Service accounts</button
  >
{/if}
{#if active}
  {@const account = active}
  <PageToolbar title={account.name}>
    {#snippet meta()}{@render status(account)}
      <CopyButton value={account.accountId} label="Copy account ID" />
      {@render toggle(account)}
    {/snippet}
  </PageToolbar>
  {#if error}<Notice variant="error">{error}</Notice>{/if}
  {#if !account.enabled}<Notice variant="warning"
      >This account’s keys cannot make requests while the account is disabled.</Notice
    >{/if}
  <div
    class="trellis-segment my-4 w-fit"
    role="group"
    aria-label="Service account"
  >
    <button
      disabled={keysLocked || busy}
      class:active={!keys}
      aria-pressed={!keys}
      onclick={() => (keys = false)}>Access</button
    >
    {#if can("httpKeysList")}<button
        disabled={busy}
        class:active={keys}
        aria-pressed={keys}
        onclick={() => (keys = true)}>API keys</button
      >{/if}
  </div>
  {#if keys && can("httpKeysList")}
    <ApiKeys {account} bind:keysLocked />
  {:else}
    <UserAccess principalId={account.accountId} serviceAccount />
  {/if}
{:else if creating}
  <PageToolbar
    title="New service account"
    description="Give an integration its own identity, then choose its access and issue a key."
  />
  <form
    class="trellis-section max-w-xl space-y-5 p-5"
    onsubmit={(e) => {
      e.preventDefault();
      void save();
    }}
  >
    {#if error}<Notice variant="error">{error}</Notice>{/if}
    <label class="trellis-field"
      ><span class="trellis-field-label">Account name</span><input
        class="input w-full"
        required
        maxlength="256"
        placeholder="Warehouse importer"
        bind:value={name}
      /></label
    >
    <button class="btn btn-primary" disabled={busy || !name.trim()}
      >Create account</button
    >
  </form>
{:else}
  <PageToolbar
    title="Service accounts"
    description="Give integrations their own roles and API keys without a user login."
  >
    {#snippet actions()}
      <button
        class="btn btn-ghost btn-square"
        aria-label="Refresh accounts"
        disabled={loading || busy}
        onclick={() => void load()}><Icon name="refresh" size={17} /></button
      >
      {#if can("serviceAccountsCreate")}<button
          class="btn btn-primary"
          disabled={busy || loading}
          onclick={() => {
            creating = true;
            error = "";
          }}><Icon name="plus" size={16} />New service account</button
        >{/if}
    {/snippet}
  </PageToolbar>
  {#if error}<Notice variant="error">{error}</Notice>{/if}
  {#if loading}<LoadingState label="Loading service accounts" />
  {:else if rows}
    {#if rows.accounts.length}
      <div class="trellis-section">
        <DataTable>
          <thead
            ><tr
              ><th class="trellis-primary">Account</th><th>Status</th><th
                class="text-right">API keys</th
              ><th></th></tr
            ></thead
          >
          <tbody>
            {#each rows.accounts as account (account.accountId)}
              <tr>
                <td class="trellis-primary">
                  <button
                    class="flex items-center gap-2 text-left font-semibold hover:underline"
                    disabled={busy}
                    onclick={() => {
                      active = account;
                      keys = false;
                      error = "";
                    }}
                    >{account.name}<Icon
                      name="chevronRight"
                      size={14}
                      class="hidden sm:block"
                    /></button
                  >
                  {#if rows.accounts.some((other) => other !== account && other.name === account.name)}<code
                      class="block break-all text-xs">{account.accountId}</code
                    >{/if}
                </td>
                <td>{@render status(account)}</td>
                <td class="text-right"
                  >{#if can("httpKeysList")}<button
                      class="btn btn-ghost btn-sm"
                      aria-label={"API keys for " + account.name}
                      disabled={busy}
                      onclick={() => {
                        active = account;
                        keys = true;
                        error = "";
                      }}>Keys <Icon name="chevronRight" size={14} /></button
                    >{/if}</td
                >
                <td class="w-12 text-right">{@render toggle(account)}</td>
              </tr>
            {/each}
          </tbody>
        </DataTable>
        {#if history.length || rows.next}<Pager
            summary={"Showing " + rows.accounts.length + " accounts"}
            canPrevious={!!history.length}
            canNext={!!rows.next}
            {busy}
            onPrevious={() => {
              cursor = history.pop();
              void load();
            }}
            onNext={() => {
              history.push(cursor);
              cursor = rows?.next;
              void load();
            }}
          />{/if}
      </div>
    {:else}<EmptyState
        title="No service accounts yet"
        description="Create one for each integration that needs its own access."
      />{/if}
    {#if can("httpKeysPreview")}<UpgradeReview />{/if}
  {/if}
{/if}
