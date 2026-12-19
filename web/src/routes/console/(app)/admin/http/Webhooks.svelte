<script lang="ts">
  import { onMount } from "svelte";
  import { newId } from "@oatscenter/trellis";
  import { apis } from "$lib/trellis-apis";
  import { getTrellis } from "$lib/trellis";
  import { getConsoleAuthority } from "$lib/console/authority.svelte.ts";
  import { canPerform } from "$lib/console/operations.ts";
  import {
    describeApi,
    installedApis,
    type Declaration,
  } from "$lib/console/http.ts";
  import { projectConsoleError } from "$lib/console/display_value.ts";
  import { isUncertainError } from "$lib/console/mutation.ts";
  import { apiLabel } from "$lib/console/plain_labels.ts";
  import Notice from "$lib/components/Notice.svelte";
  import LoadingState from "$lib/components/LoadingState.svelte";
  import CopyButton from "$lib/components/CopyButton.svelte";
  import EmptyState from "$lib/components/EmptyState.svelte";
  import Icon from "$lib/components/Icon.svelte";
  import Pager from "$lib/components/Pager.svelte";

  type Hook = apis.auth.HttpHooksListOutput["items"][number];
  type Delivery = apis.auth.HttpHooksDeliveriesOutput["items"][number];
  type Cursor = apis.auth.HttpHooksListOutput["next"];
  let { locked = $bindable(false) }: { locked: boolean } = $props();
  const client = getTrellis();
  const auth = getConsoleAuthority();
  const can = (operation: string) => canPerform(auth.authority, operation);
  const catalog = $derived(can("httpApisList"));
  let hooks = $state.raw<Hook[]>([]);
  let deliveries = $state.raw<Delivery[]>([]);
  let receiver = $state.raw<Hook>();
  let history = $state<Cursor[]>([]);
  let cursor = $state<Cursor>();
  let next = $state<Cursor>();
  let draft = $state(false);
  let choices = $state.raw<Awaited<ReturnType<typeof installedApis>>>([]);
  let apiId = $state("");
  let generation = $state("");
  let revision = $state("");
  let options = $state.raw<Declaration["hooks"]>([]);
  let hook = $state("");
  let issuer = $state("");
  let url = $state("");
  let filters = $state("{}");
  let error = $state("");
  let secret = $state("");
  let busy = $state(false);
  let loading = $state(true);
  const idempotency = () => newId("idempotencyKey");

  async function load(reset = false) {
    if (reset) {
      history = [];
      cursor = undefined;
    }
    loading = true;
    error = "";
    try {
      if (receiver) {
        const result = await client
          .httpHooksDeliveries({
            subscriptionId: receiver.subscriptionId,
            after: cursor,
          })
          .orThrow();
        deliveries = result.items;
        next = result.next;
      } else {
        const result = await client.httpHooksList({ after: cursor }).orThrow();
        hooks = result.items;
        next = result.next;
      }
    } catch (e) {
      error = projectConsoleError(e).message;
      hooks = [];
      deliveries = [];
      next = undefined;
    } finally {
      loading = false;
    }
  }
  onMount(() => {
    void load();
  });
  async function change(action: () => Promise<unknown>, question: string) {
    if (busy || !confirm(question)) return;
    busy = true;
    locked = true;
    error = "";
    try {
      const result = await action();
      if (
        result &&
        typeof result === "object" &&
        "signingSecret" in result &&
        typeof result.signingSecret === "string"
      )
        secret = result.signingSecret;
      draft = false;
      await load();
    } catch (e) {
      error = isUncertainError(e)
        ? "The result is unknown. Check the list before trying again."
        : projectConsoleError(e).message;
    } finally {
      busy = false;
      locked = !!secret;
    }
  }
  async function create() {
    busy = true;
    error = "";
    try {
      if (catalog) choices = await installedApis(client);
      apiId = "";
      generation = "";
      revision = "";
      hook = "";
      url = "";
      filters = "{}";
      issuer = "";
      options = [];
      draft = true;
    } catch {
      error = "Couldn’t load installed APIs. Try again.";
    } finally {
      busy = false;
    }
  }
  async function choose(id: string) {
    apiId = id;
    hook = "";
    options = [];
    error = "";
    const api = choices.find((a) => a.apiId === id);
    if (!api) return;
    busy = true;
    try {
      options = (await describeApi(client, api)).hooks.filter(
        (h) => !h.customer,
      );
      generation = api.generation.toString();
      revision = api.revision.toString();
    } catch {
      apiId = "";
      error = "Couldn’t load system hooks. Select an API to retry.";
    } finally {
      busy = false;
    }
  }
</script>

{#if error}<Notice variant="error">{error}</Notice>{/if}
{#if secret}
  <div class="trellis-section max-w-2xl space-y-3 p-5" role="status">
    <h2 class="font-semibold">Save the signing secret now</h2>
    <p>This is the only time you can copy it. Use it to verify deliveries.</p>
    <div class="flex items-center gap-2">
      <code class="break-all">{secret}</code><CopyButton
        value={secret}
        label="Copy secret"
      />
    </div>
    <button
      class="btn btn-primary"
      onclick={() => {
        secret = "";
        locked = false;
      }}>I’ve saved it</button
    >
  </div>
{:else if draft}
  <form
    class="trellis-section max-w-2xl p-5"
    onsubmit={(e) => {
      e.preventDefault();
      void change(
        () => {
          const input = apis.auth.API.actions[
            "rpc:HttpHooks.Create"
          ].input.decode({
            apiId,
            generation,
            revision,
            hook,
            url,
            filters: JSON.parse(filters),
            issuerPem: issuer || undefined,
            idempotencyKey: idempotency(),
          });
          return client.httpHooksCreate(input).orThrow();
        },
        "Send all matching events from " + hook + " to " + url + "?",
      );
    }}
  >
    <fieldset class="min-w-0 space-y-4" disabled={busy}>
      <h2 class="font-semibold">New system webhook</h2>
      {#if catalog}
        <label class="trellis-field"
          >HTTP API<select
            class="select w-full"
            required
            value={apiId}
            onchange={(e) => void choose(e.currentTarget.value)}
          >
            <option value="">Choose an API</option>
            {#each choices as api (api.apiId)}
              <option value={api.apiId}>{api.label}</option>
            {/each}
          </select></label
        >
        {#if choices.find((api) => api.apiId === apiId)?.showIdentity}<code
            class="block break-all text-xs text-base-content/75">{apiId}</code
          >{/if}
        {#if busy}<LoadingState label="Loading system hooks" />
        {:else if !choices.length}<p>
            Install an HTTP declaration with a system hook first.
          </p>
        {:else if apiId && !options.length}<p>
            This declaration has no system hooks. Choose an API with an event
            export.
          </p>
        {:else if options.length}
          <label class="trellis-field"
            >System hook<select
              class="select w-full"
              required
              bind:value={hook}
            >
              <option value="">Choose a hook</option>
              {#each options as item (item.name)}<option value={item.name}
                  >{item.name} · {apiLabel(item.apiId)} / {item.target}</option
                >{/each}
            </select></label
          >
        {/if}
      {:else}
        <p>
          Ask the API publisher for the installed declaration and system hook
          details.
        </p>
        <label class="trellis-field"
          >HTTP API ID<input
            class="input w-full"
            required
            bind:value={apiId}
          /></label
        >
        <label class="trellis-field"
          >Installation generation<input
            class="input"
            pattern="[1-9][0-9]*"
            required
            bind:value={generation}
          /></label
        >
        <label class="trellis-field"
          >Published revision<input
            class="input"
            pattern="[1-9][0-9]*"
            required
            bind:value={revision}
          /></label
        >
        <label class="trellis-field"
          >System hook<input
            class="input w-full"
            required
            bind:value={hook}
          /></label
        >
      {/if}
      {#if hook}
        <label class="trellis-field"
          >Destination URL<input
            class="input w-full"
            placeholder="https://partner.example/events"
            type="url"
            required
            bind:value={url}
          /></label
        >
        <details class="space-y-3">
          <summary class="cursor-pointer text-sm"
            >Event filters and private certificates</summary
          >
          <label class="trellis-field"
            >Parameter filters (JSON)<textarea
              class="textarea w-full"
              bind:value={filters}
            ></textarea></label
          >
          <label class="trellis-field"
            >Private issuer certificate (optional PEM)<textarea
              class="textarea w-full"
              bind:value={issuer}
            ></textarea></label
          >
        </details>
      {/if}
      <button class="btn btn-primary" disabled={!hook || !url}
        >Create webhook</button
      >
      <button
        class="btn btn-ghost"
        type="button"
        onclick={() => {
          draft = false;
          error = "";
        }}>Cancel</button
      >
    </fieldset>
  </form>
{:else}
  <fieldset disabled={busy || loading} class="min-w-0 space-y-4">
    <div class="flex flex-wrap items-center gap-3">
      {#if receiver}
        <button
          class="btn btn-ghost"
          onclick={() => {
            receiver = undefined;
            void load(true);
          }}>Back to webhooks</button
        >
        <h2 class="font-semibold">{receiver.hook} deliveries</h2>
      {:else}
        <p class="mr-auto text-sm text-base-content/75">
          System hooks export events. Customers manage their own subscriptions
          over HTTP.
        </p>
        {#if can("httpHooksCreate")}<button
            class="btn btn-primary"
            onclick={() => void create()}
            ><Icon name="plus" size={16} />New system webhook</button
          >{/if}
      {/if}
      <button
        class="btn btn-ghost btn-square"
        aria-label="Refresh webhooks"
        onclick={() => void load()}><Icon name="refresh" size={16} /></button
      >
    </div>
    {#if loading}<LoadingState label="Loading webhooks" />
    {:else if !error && !receiver && !hooks.length}<EmptyState
        title="No outgoing webhooks"
        description="Declare an event hook in IDL, then connect a destination."
      />
    {:else}
      <div class="trellis-section divide-y divide-base-300">
        {#if receiver}
          {#each deliveries as d (d.deliveryId)}
            <div class="flex flex-wrap items-center gap-3 p-4">
              <span>{d.state} · {d.attempts} attempts</span><code
                >{d.deliveryId}</code
              >
              {#if d.state === "dead" && can("httpHooksReplay")}<button
                  class="btn btn-outline btn-sm"
                  onclick={() =>
                    change(
                      () =>
                        client
                          .httpHooksReplay({
                            deliveryId: d.deliveryId,
                            idempotencyKey: idempotency(),
                          })
                          .orThrow(),
                      "Retry delivery " + d.deliveryId + "?",
                    )}>Replay</button
                >{/if}
            </div>
          {:else}<p class="p-5">No deliveries.</p>{/each}
        {:else}
          {#each hooks as h (h.subscriptionId)}
            {@const args = {
              subscriptionId: h.subscriptionId,
              expectedRevision: h.revision,
            }}
            <details class="space-y-3 p-4">
              <summary
                >{apiLabel(h.apiId)} / {h.hook} · {h.customer
                  ? "Customer"
                  : "System"} · {h.active ? "Enabled" : "Inactive"} · {h.pending.toString()}
                pending · {h.failed.toString()} failed</summary
              >
              <p class="break-all">{h.url}</p>
              <code>{h.subscriptionId}</code>
              <button
                class="btn btn-outline btn-sm"
                disabled={!can("httpHooksDeliveries")}
                onclick={() => {
                  receiver = h;
                  void load(true);
                }}>View deliveries</button
              >
              {#if h.possibleGap}<Notice variant="warning"
                  >Some events may have expired before delivery.</Notice
                >{/if}
              {#if h.suspended && !h.customer && !h.disabled && can("httpHooksResume")}
                <button
                  class="btn btn-outline btn-sm"
                  onclick={() =>
                    change(
                      () =>
                        client
                          .httpHooksResume({
                            ...args,
                            idempotencyKey: idempotency(),
                          })
                          .orThrow(),
                      "Start sending new events to " +
                        h.url +
                        "? First stop delivery on the previous installation.",
                    )}>Approve destination</button
                >
              {/if}
              {#if h.active && !h.customer && can("httpHooksRotate")}
                <button
                  class="btn btn-outline btn-sm"
                  onclick={() =>
                    change(
                      () =>
                        client
                          .httpHooksRotate({
                            ...args,
                            idempotencyKey: idempotency(),
                          })
                          .orThrow(),
                      "Rotate signing secret for " + h.hook + "?",
                    )}>Rotate</button
                >
              {/if}
              <button
                disabled={h.disabled || !can("httpHooksDisable")}
                class="btn btn-error btn-sm"
                onclick={() =>
                  change(
                    () =>
                      client
                        .httpHooksDisable({
                          ...args,
                          idempotencyKey: idempotency(),
                        })
                        .orThrow(),
                    "Stop delivery to " + h.url + "?",
                  )}>Disable</button
              >
            </details>
          {:else}<p class="p-5">No outgoing webhooks.</p>{/each}
        {/if}
      </div>
      {#if history.length || next}<Pager
          summary={receiver ? "Deliveries" : "Webhooks"}
          canPrevious={!!history.length}
          canNext={!!next}
          {busy}
          onPrevious={() => {
            cursor = history.pop();
            void load();
          }}
          onNext={() => {
            history.push(cursor);
            cursor = next;
            void load();
          }}
        />{/if}
    {/if}
  </fieldset>
{/if}
