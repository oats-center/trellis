<script lang="ts">
  import { untrack } from "svelte";
  import { newId } from "@oatscenter/trellis";
  import { apis } from "$lib/trellis-apis";
  import { getTrellis, trellisUrl } from "$lib/trellis";
  import { getConsoleAuthority } from "$lib/console/authority.svelte.ts";
  import { canPerform } from "$lib/console/operations.ts";
  import {
    describeApi,
    type Installation,
    type Declaration,
  } from "$lib/console/http.ts";
  import {
    projectConsoleError,
    displayJson,
  } from "$lib/console/display_value.ts";
  import { isUncertainError } from "$lib/console/mutation.ts";
  import { apiLabel } from "$lib/console/plain_labels.ts";
  import { resolve } from "$app/paths";
  import PageToolbar from "$lib/components/PageToolbar.svelte";
  import Notice from "$lib/components/Notice.svelte";
  import LoadingState from "$lib/components/LoadingState.svelte";
  import CopyButton from "$lib/components/CopyButton.svelte";
  import Icon from "$lib/components/Icon.svelte";
  import EmptyState from "$lib/components/EmptyState.svelte";
  import ActionMenu from "$lib/components/ActionMenu.svelte";
  import Pager from "$lib/components/Pager.svelte";
  import StatusBadge from "$lib/components/StatusBadge.svelte";
  import Webhooks from "./Webhooks.svelte";

  const client = getTrellis();
  const auth = getConsoleAuthority();
  const can = (operation: string) => canPerform(auth.authority, operation);
  const catalog = $derived(can("httpApisList"));
  let showHooks = $state(false);
  let locked = $state(false);
  let rows = $state.raw<apis.auth.HttpApisListOutput>();
  let cursor = $state<string>();
  let history = $state<(string | undefined)[]>([]);
  let busy = $state(false);
  let error = $state("");
  let api = $state.raw<Installation>();
  let declaration = $state.raw<Declaration>();
  let revision = $state<bigint>();
  let publishing = $state(false);
  let segment = $state("");
  let origins = $state("");
  let advanced = $state(false);
  let request = $state("");
  let review = $state.raw<{
    request: apis.auth.HttpApisReviewInput;
    value: apis.auth.HttpApisReviewOutput;
  }>();
  const base = new URL("/api/", trellisUrl).href;
  async function run(action: () => Promise<void>, question?: string) {
    if (busy || (question && !confirm(question))) return;
    busy = true;
    error = "";
    try {
      await action();
    } catch (e) {
      error = isUncertainError(e)
        ? "Couldn’t confirm the change. Refresh the list before trying again."
        : projectConsoleError(e).message;
    } finally {
      busy = false;
    }
  }
  async function load() {
    api = undefined;
    advanced = false;
    request = "";
    review = undefined;
    publishing = false;
    rows = undefined;
    let page = await client.httpApisList({ after: cursor }).orThrow();
    while (!page.installations.length && history.length) {
      cursor = history.pop();
      page = await client.httpApisList({ after: cursor }).orThrow();
    }
    rows = page;
  }
  $effect(() => {
    if (catalog) untrack(() => void run(load));
  });
  async function inspect(item: Installation, at = item.revision) {
    api = item;
    revision = at;
    declaration = undefined;
    publishing = false;
    declaration = await describeApi(client, item, at);
  }
  async function submitReview() {
    if (!review) {
      const input = apis.auth.API.actions["rpc:HttpApis.Review"].input.decode(
        JSON.parse(request),
      );
      const source = {
        apiId: input.apiId,
        packageEvidence: input.packageEvidence,
      };
      review = {
        request: source,
        value: await client.httpApisReview(source).orThrow(),
      };
      return;
    }
    const input = {
      ...review.request,
      reviewDigest: review.value.reviewDigest,
      idempotencyKey: newId("idempotencyKey"),
    };
    const installed =
      review.value.revision > 1n
        ? await client.httpApisUpdate(input).orThrow()
        : await client.httpApisInstall(input).orThrow();
    advanced = false;
    review = undefined;
    request = "";
    await inspect(installed);
  }
  function publish(item: Installation, mount?: Installation["mounts"][number]) {
    const path = mount?.segment ?? segment;
    void run(
      async () => {
        api = await client
          .httpMountsApply({
            apiId: item.apiId,
            generation: item.generation,
            revision: item.revision,
            segment: path,
            origins: mount?.origins ?? origins.split(/\s+/).filter(Boolean),
            startsEnabled: mount?.startsEnabled ?? true,
            mountId: mount?.mountId,
            expectedVersion: mount?.version,
            idempotencyKey: newId("idempotencyKey"),
          })
          .orThrow();
        publishing = false;
      },
      "Publish the latest routes at /api/" + path + "?",
    );
  }
</script>

{#if api || advanced}
  <button
    class="btn btn-ghost btn-sm mb-3 -ml-2"
    disabled={busy}
    onclick={() => void run(load)}
    ><Icon name="chevronRight" size={16} class="rotate-180" />HTTP APIs</button
  >
{/if}
{#if error}<Notice variant="error" class="mb-4">{error}</Notice>{/if}
{#if advanced}
  <PageToolbar
    title="Review an IDL package"
    description="Installing a declaration leaves existing paths unchanged. Publish separately when ready."
  />
  <form
    class="trellis-section max-w-3xl space-y-4 p-5"
    onsubmit={(e) => {
      e.preventDefault();
      void run(submitReview);
    }}
  >
    {#if review}
      {@const update = review.value.revision > 1n}
      <h2 class="font-semibold break-all">{review.value.apiId}</h2>
      {#each review.value.targets as target (target)}<code
          class="block break-all text-sm">{target}</code
        >{/each}
      {#each review.value.changes as issue (issue)}<Notice variant="warning"
          >{issue}</Notice
        >{/each}
      <details>
        <summary class="cursor-pointer">OpenAPI document</summary>
        <pre class="overflow-auto text-xs">{displayJson(
            review.value.openapi,
          )}</pre>
      </details>
      <button
        class="btn btn-primary"
        disabled={busy ||
          !!review.value.changes.length ||
          !can(update ? "httpApisUpdate" : "httpApisInstall")}
        >{update ? "Install update" : "Install API"}</button
      >
      <button
        class="btn btn-ghost"
        type="button"
        disabled={busy}
        onclick={() => (review = undefined)}>Edit request</button
      >
    {:else}
      <label class="trellis-field">
        <span class="trellis-field-label">HTTP API review request (JSON)</span>
        <textarea
          class="textarea h-48 w-full font-mono"
          required
          bind:value={request}
          disabled={busy}
        ></textarea>
        <span class="trellis-field-help"
          >Include the full <code>apiId</code> and locked
          <code>packageEvidence</code>. For a local package, run
          <code>trellis http review</code> in its directory.</span
        >
      </label>
      <button class="btn btn-primary" disabled={busy || !request.trim()}
        >Review package</button
      >
    {/if}
  </form>
{:else if api}
  {@const item = api}
  {@const latest = revision === item.revision}
  <PageToolbar
    title={declaration?.title || apiLabel(item.apiId)}
    description={declaration?.description}
  >
    {#snippet actions()}
      {#if !publishing && can("httpMountsApply") && latest}
        <button
          class="btn btn-primary"
          disabled={busy || !declaration}
          onclick={() => {
            segment = "";
            origins = "";
            publishing = true;
          }}><Icon name="plus" size={16} />Publish a path</button
        >
      {/if}
      {#if can("httpApisRetire")}
        <ActionMenu ariaLabel="API actions">
          <li>
            <button
              class="text-error"
              disabled={busy || item.mounts.some((m) => m.enabled)}
              onclick={() =>
                void run(
                  async () => {
                    await client
                      .httpApisRetire({
                        apiId: item.apiId,
                        generation: item.generation,
                        revision: item.revision,
                        idempotencyKey: newId("idempotencyKey"),
                      })
                      .orThrow();
                    await load();
                  },
                  "Retire " + item.apiId + "?",
                )}>Retire API</button
            >
          </li>
        </ActionMenu>
      {/if}
    {/snippet}
  </PageToolbar>
  <div class="space-y-6">
    {#if publishing}
      <form
        class="trellis-section max-w-2xl space-y-4 p-5"
        onsubmit={(e) => {
          e.preventDefault();
          publish(item);
        }}
      >
        <h2 class="font-semibold">Publish all declared routes</h2>
        <label class="trellis-field"
          ><span class="trellis-field-label">Base path</span>
          <span class="input flex w-full items-center"
            ><code>/api/</code><input
              class="min-w-0 grow"
              required
              pattern="[a-z0-9][a-z0-9_\-]*"
              maxlength="128"
              placeholder="orders"
              bind:value={segment}
            /></span
          >
          <span class="trellis-field-help break-all">{base}{segment}</span>
        </label>
        <details>
          <summary class="cursor-pointer text-sm"
            >Browser access (optional)</summary
          >
          <label class="trellis-field mt-3"
            >Allowed origins, one per line<textarea
              class="textarea w-full"
              placeholder="https://partner.example"
              bind:value={origins}
            ></textarea></label
          >
        </details>
        {#if declaration?.routes.some((r) => r.anonymous)}<Notice
            variant="warning"
            >Anyone can call routes marked public without a key.</Notice
          >{/if}
        <button class="btn btn-primary" disabled={busy}>Publish</button>
        <button
          type="button"
          class="btn btn-ghost"
          disabled={busy}
          onclick={() => (publishing = false)}>Cancel</button
        >
      </form>
    {:else}
      <section>
        <h2 class="mb-2 font-semibold">Base paths</h2>
        {#if item.mounts.length}
          <div class="trellis-section divide-y divide-base-300">
            {#each item.mounts as mount (mount.mountId)}
              <div class="flex flex-wrap items-center gap-2 px-4 py-3">
                <div class="min-w-0 flex-1">
                  <code class="break-all text-sm">/api/{mount.segment}</code
                  ><CopyButton
                    value={base + mount.segment}
                    label="Copy base URL"
                  />
                  {#if mount.origins.length}<p
                      class="break-all text-xs text-base-content/70"
                    >
                      Browser origins · {mount.origins.join(", ")}
                    </p>{/if}
                  {#if !mount.startsEnabled}<p class="text-sm">
                      New operations paused
                    </p>{/if}
                </div>
                <StatusBadge
                  label={!mount.enabled
                    ? "Disabled"
                    : mount.revision === item.revision
                      ? "Published"
                      : "Update available"}
                  status={!mount.enabled
                    ? "offline"
                    : mount.revision === item.revision
                      ? "healthy"
                      : "degraded"}
                />
                {#if mount.revision !== item.revision}<button
                    class="btn btn-sm btn-ghost"
                    disabled={busy}
                    onclick={() =>
                      void run(() => inspect(item, mount.revision))}
                    >View pinned routes</button
                  >{/if}
                {#if !mount.enabled || mount.revision !== item.revision}
                  {#if can("httpMountsApply")}<button
                      class="btn btn-sm btn-outline"
                      disabled={busy || !latest || !declaration}
                      onclick={() => publish(item, mount)}
                      >Publish latest</button
                    >{/if}
                {/if}
                {#if mount.enabled && can("httpMountsDisable")}
                  <ActionMenu ariaLabel={"Actions for /api/" + mount.segment}
                    ><li>
                      <button
                        class="text-error"
                        disabled={busy}
                        onclick={() =>
                          void run(
                            async () => {
                              api = await client
                                .httpMountsDisable({
                                  mountId: mount.mountId,
                                  expectedVersion: mount.version,
                                  idempotencyKey: newId("idempotencyKey"),
                                })
                                .orThrow();
                            },
                            "Disable /api/" +
                              mount.segment +
                              " and suspend its customer webhooks?",
                          )}>Disable path</button
                      >
                    </li></ActionMenu
                  >
                {/if}
              </div>
            {/each}
          </div>
        {:else}<p class="text-sm text-base-content/70">
            No public URL yet. Publish a path to make these routes available.
          </p>{/if}
      </section>
    {/if}
    {#if declaration}
      <section>
        <div class="mb-2 flex flex-wrap items-center justify-between gap-2">
          <h2 class="font-semibold">
            {latest ? "Routes in the latest IDL" : "Routes in the pinned IDL"}
          </h2>
          {#if !latest}<button
              class="btn btn-outline btn-sm"
              disabled={busy}
              onclick={() => void run(() => inspect(item))}
              >View latest routes</button
            >{/if}
        </div>
        <div class="trellis-section divide-y divide-base-300">
          {#each declaration.routes as route (route.method + " " + route.path)}
            <div
              class="flex flex-wrap items-center gap-x-4 gap-y-1 px-4 py-3 text-sm"
            >
              <code class="w-16 font-semibold">{route.method}</code><code
                class="min-w-0 flex-1 break-all">{route.path}</code
              >
              <span
                class="order-last w-full break-all text-base-content/75 sm:order-none sm:w-auto"
                >{apiLabel(route.apiId)} · {route.action}</span
              >
              <StatusBadge
                label={route.anonymous ? "Public" : "API key"}
                status={route.anonymous ? "degraded" : "offline"}
              />
            </div>
          {:else}<p class="p-4 text-sm">
              This API declares webhooks only.
            </p>{/each}
          {#each declaration.hooks as hook (hook.name)}
            <div
              class="flex flex-wrap items-center gap-x-4 gap-y-1 px-4 py-3 text-sm"
            >
              <span class="w-16 font-semibold">Hook</span><code
                class="flex-1 break-all">{hook.name}</code
              ><span
                class="order-last w-full break-all text-base-content/75 sm:order-none sm:w-auto"
                >{apiLabel(hook.apiId)} · {hook.target}</span
              ><StatusBadge label={hook.customer ? "Customer" : "System"} />
            </div>
          {/each}
        </div>
      </section>
      {#if can("serviceAccountsList") || can("httpKeysList")}
        <div class="flex flex-wrap items-center gap-2">
          <span class="mr-2 w-full text-sm font-medium sm:w-auto"
            >Manage keys</span
          >
          {#if can("serviceAccountsList")}<a
              class="btn btn-outline btn-sm"
              href={resolve("/console/admin/service-accounts")}
              >Service accounts<Icon name="chevronRight" size={14} /></a
            >{/if}
          {#if can("httpKeysList")}<a
              class="btn btn-outline btn-sm"
              href={resolve("/console/profile/keys")}
              >Personal API keys<Icon name="chevronRight" size={14} /></a
            >{/if}
        </div>
      {/if}
    {:else if busy}<LoadingState label="Reading IDL" />{/if}
    <details class="text-sm">
      <summary class="cursor-pointer">Installation details</summary>
      <p class="mt-2 break-all">
        API ID <code>{item.apiId}</code><CopyButton value={item.apiId} />
      </p>
      <p>
        Generation {item.generation.toString()} · Revision {revision?.toString()}
      </p>
      <p>Disable all paths and system webhooks before retiring an API.</p>
    </details>
  </div>
{:else}
  <PageToolbar
    title="HTTP APIs"
    description="Publish routes declared in service IDL and manage outgoing webhooks."
  >
    {#snippet actions()}
      {#if catalog && !showHooks}
        <button
          class="btn btn-ghost btn-square"
          aria-label="Refresh HTTP APIs"
          disabled={busy}
          onclick={() => void run(load)}
          ><Icon name="refresh" size={17} /></button
        >
        {#if can("httpApisReview")}
          <ActionMenu
            label="Advanced"
            buttonBaseClass="btn btn-outline btn-sm"
            widthClass="w-60"
          >
            <li>
              <button
                disabled={busy}
                onclick={() => {
                  advanced = true;
                  error = "";
                }}>Review and install package</button
              >
            </li>
          </ActionMenu>
        {/if}
      {/if}
    {/snippet}
  </PageToolbar>
  {#if catalog && can("httpHooksList")}
    <div class="trellis-segment mb-5 w-fit" role="group" aria-label="HTTP APIs">
      <button
        class:active={!showHooks}
        aria-pressed={!showHooks}
        disabled={locked || busy}
        onclick={() => (showHooks = false)}>Installed APIs</button
      >
      <button
        class:active={showHooks}
        aria-pressed={showHooks}
        disabled={busy}
        onclick={() => {
          showHooks = true;
          error = "";
        }}>Outgoing webhooks</button
      >
    </div>
  {/if}
  {#if (showHooks || !catalog) && can("httpHooksList")}<Webhooks bind:locked />
  {:else if busy}<LoadingState label="Loading HTTP APIs" />
  {:else if rows}
    {#if rows.installations.length}
      <div class="trellis-section divide-y divide-base-300">
        {#each rows.installations as item (item.apiId)}
          {@const paths = item.mounts.filter((m) => m.enabled)}
          <button
            class="flex w-full items-center gap-3 px-4 py-4 text-left hover:bg-base-200"
            onclick={() => void run(() => inspect(item))}
          >
            <span class="min-w-0 flex-1">
              <span class="block font-semibold break-words"
                >{apiLabel(item.apiId)}</span
              >
              {#if rows.installations.some((other) => other !== item && apiLabel(other.apiId) === apiLabel(item.apiId))}
                <code class="block break-all text-xs text-base-content/70"
                  >{item.apiId}</code
                >
              {/if}
              {#each paths as path (path.mountId)}<code
                  class="mt-1 block break-all text-sm">/api/{path.segment}</code
                >{/each}
            </span>
            <StatusBadge
              label={!paths.length
                ? "Unpublished"
                : paths.some((m) => m.revision !== item.revision)
                  ? "Update available"
                  : "Published"}
              status={!paths.length
                ? "offline"
                : paths.some((m) => m.revision !== item.revision)
                  ? "degraded"
                  : "healthy"}
            />
            <Icon name="chevronRight" size={16} />
          </button>
        {/each}
        {#if history.length || rows.next}<Pager
            summary={"Showing " + rows.installations.length + " APIs"}
            canPrevious={!!history.length}
            canNext={!!rows.next}
            onPrevious={() => {
              cursor = history.pop();
              void run(load);
            }}
            onNext={() => {
              history.push(cursor);
              cursor = rows?.next;
              void run(load);
            }}
          />{/if}
      </div>
    {:else}
      <EmptyState
        title="No HTTP APIs installed"
        description="Declare routes in your service package, then review and install the declaration before publishing a path."
      />
    {/if}
    <details class="mt-5 max-w-2xl text-sm" open={!rows.installations.length}>
      <summary class="cursor-pointer font-medium"
        >How to publish an API from service IDL</summary
      >
      <div class="mt-3 space-y-3">
        <p>
          Declare routes beside the service API. This example exposes the Orders
          RPC.
        </p>
        <pre class="overflow-auto rounded-field bg-base-200 p-3"><code
            >{'http Partner@v1 {\n  title "Partner";\n  description "Place an order.";\n  post "/orders" { rpc orders.Create; status 201; }\n}'}</code
          ></pre>
        <p>
          From the package directory, review the targets and install the
          approved declaration.
        </p>
        <pre class="overflow-auto rounded-field bg-base-200 p-3"><code
            >trellis update
trellis http review Partner
trellis http install Partner --review-digest "$REVIEW_DIGEST"</code
          ></pre>
        <p>
          Use the digest from the review. Refresh this list, open Partner and
          select <strong>Publish a path</strong>.
        </p>
      </div>
    </details>
  {/if}
{/if}
