<script lang="ts">
  import { onDestroy, untrack } from "svelte";
  import { newId } from "@oatscenter/trellis";
  import { apis } from "$lib/trellis-apis";
  import { getTrellis } from "$lib/trellis";
  import { getConsoleAuthority } from "$lib/console/authority.svelte.ts";
  import { canPerform } from "$lib/console/operations.ts";
  import { RequestScope } from "$lib/console/request_scope.ts";
  import { projectConsoleError } from "$lib/console/display_value.ts";
  import { isUncertainError } from "$lib/console/mutation.ts";
  import PageToolbar from "$lib/components/PageToolbar.svelte";
  import Notice from "$lib/components/Notice.svelte";
  import LoadingState from "$lib/components/LoadingState.svelte";
  import CopyButton from "$lib/components/CopyButton.svelte";

  type Installation = apis.auth.HttpApisListOutput["installations"][number];
  type Account = apis.auth.ServiceAccountsListOutput["accounts"][number];
  type Key = apis.auth.HttpKeysListOutput["keys"][number];
  type Hook = apis.auth.HttpHooksListOutput["items"][number];
  type Approval = apis.auth.HttpKeysScopeOutput["capabilities"][number];
  type Delivery = apis.auth.HttpHooksDeliveriesOutput["items"][number];
  const client = getTrellis();
  const auth = getConsoleAuthority();
  const scope = new RequestScope("HTTP access");
  const ownerScope = new RequestScope("Key owners");
  const tabs = $derived(
    [
      { name: "Keys", rpc: "httpKeysList" },
      { name: "Service accounts", rpc: "serviceAccountsList" },
      { name: "Published APIs", rpc: "httpApisList" },
      { name: "Outgoing webhooks", rpc: "httpHooksList" },
    ].filter((t) => canPerform(auth.authority, t.rpc)),
  );
  let previewInput = $state("");
  let impact = $state.raw<{
    review: apis.auth.HttpKeysPreviewInput;
    page: apis.auth.HttpKeysPreviewOutput;
  }>();
  let selections = $state<string[]>([]);
  let chosenTab = $state("");
  const tab = $derived(chosenTab || tabs[0]?.name || "");
  let accounts = $state.raw<Account[]>([]);
  let owners = $state.raw<Account[]>([]);
  let ownerError = $state("");
  let pickerError = $state("");
  let picking = $state(false);
  let keys = $state.raw<Key[]>([]);
  let approvals = $state.raw<Approval[]>([]);
  let installations = $state.raw<Installation[]>([]);
  let hooks = $state.raw<Hook[]>([]);
  let deliveries = $state.raw<Delivery[]>([]);
  let owner = $state<Account["accountId"] | "">("");
  let key = $state.raw<Key>();
  let receiver = $state.raw<Hook>();
  let review = $state.raw<{
    request: apis.auth.HttpApisReviewInput;
    value: apis.auth.HttpApisReviewOutput;
  }>();
  let request = $state("");
  let name = $state("");
  let apiId = $state("");
  let generation = $state("1");
  let grants = $state<Approval[]>([]);
  let grant = $state("");
  let segment = $state("");
  let origins = $state("");
  let hook = $state("");
  let url = $state("");
  let filters = $state("{}");
  let issuer = $state("");
  let secret = $state("");
  let error = $state("");
  let loading = $state(false);
  let busy = $state(false);
  let cursor = $state<string>();
  let history = $state<(string | undefined)[]>([]);
  let next = $state<string>();
  let draft = $state(false);
  const account = $derived(owners.find((a) => a.accountId === owner));
  const selected = $derived(installations.find((a) => a.apiId === apiId));
  const idempotency = () => newId("idempotencyKey");

  const cursorId = (after?: string) =>
    after
      ? apis.auth.API.actions["rpc:HttpKeys.List"].input.decode({ after }).after
      : undefined;
  async function load(reset = false, refreshOwners = false) {
    picking = false;
    pickerError = "";
    if (reset) {
      cursor = undefined;
      impact = undefined;
      selections = [];
      history = [];
      draft = false;
      secret = "";
      error = "";
      review = undefined;
      grants = [];
      name = "";
      key = undefined;
      apiId = "";
    }
    const token = scope.begin();
    const serviceAccountId = owner || undefined;
    const after = cursor;
    const target = tab;
    const destination = receiver;
    loading = true;
    next = undefined;
    try {
      if (target === "Keys") {
        if (
          (refreshOwners || !owners.length) &&
          canPerform(auth.authority, "serviceAccountsList")
        ) {
          const request = ownerScope.begin();
          ownerError = "";
          void allPages(async (after) => {
            const r = await client
              .serviceAccountsList({ after: cursorId(after) })
              .orThrow();
            return { items: r.accounts, next: r.next };
          }).then(
            (rows) => {
              if (ownerScope.isCurrent(request)) owners = rows;
            },
            () => {
              if (ownerScope.isCurrent(request))
                ownerError =
                  "Couldn’t load service accounts. Refresh to try again.";
            },
          );
        }
        const list = await client
          .httpKeysList({ serviceAccountId, after: cursorId(after) })
          .orThrow();
        if (!scope.isCurrent(token)) return;
        keys = list.keys;
        next = list.next;
      } else if (target === "Published APIs") {
        const r = await client.httpApisList({ after }).orThrow();
        if (scope.isCurrent(token)) {
          installations = r.installations;
          next = r.next;
        }
      } else if (target === "Service accounts") {
        const r = await client
          .serviceAccountsList({ after: cursorId(after) })
          .orThrow();
        if (scope.isCurrent(token)) {
          accounts = r.accounts;
          next = r.next;
        }
      } else if (destination) {
        const r = await client
          .httpHooksDeliveries({
            subscriptionId: destination.subscriptionId,
            after: cursorId(after),
          })
          .orThrow();
        if (scope.isCurrent(token)) {
          deliveries = r.items;
          next = r.next;
        }
      } else {
        const r = await client
          .httpHooksList({ after: cursorId(after) })
          .orThrow();
        if (scope.isCurrent(token)) {
          hooks = r.items;
          next = r.next;
        }
      }
    } catch (e) {
      if (scope.isCurrent(token)) {
        keys = [];
        accounts = [];
        installations = [];
        hooks = [];
        deliveries = [];
        error = projectConsoleError(e).message;
      }
    } finally {
      if (scope.settle(token)) loading = false;
    }
  }
  async function allPages<T>(
    read: (after?: string) => Promise<{ items: readonly T[]; next?: string }>,
  ) {
    const rows: T[] = [];
    const seen: string[] = [];
    let after: string | undefined;
    do {
      const result = await read(after);
      rows.push(...result.items);
      after = result.next;
      if (after && (seen.includes(after) || seen.length >= 100))
        throw new Error("The list could not be loaded completely.");
      if (after) seen.push(after);
    } while (after);
    return rows;
  }
  async function openKey(item?: Key) {
    const token = scope.begin();
    picking = true;
    pickerError = "";
    const serviceAccountId = owner || undefined;
    try {
      const [rights, apis] = await Promise.all([
        allPages(async (after) => {
          const r = await client
            .httpKeysScope({ serviceAccountId, after })
            .orThrow();
          return { items: r.capabilities, next: r.next };
        }),
        !item && canPerform(auth.authority, "httpApisList")
          ? allPages(async (after) => {
              const r = await client.httpApisList({ after }).orThrow();
              return { items: r.installations, next: r.next };
            })
          : [],
      ]);
      if (!scope.isCurrent(token)) return;
      key = item;
      approvals = rights;
      installations = apis;
      grants = rights.filter((a) =>
        item?.approvals.some(
          (old) =>
            old.capabilityId === a.capabilityId &&
            old.consentRevision === a.consentRevision &&
            old.identityGeneration === a.identityGeneration,
        ),
      );
      name = "";
      apiId = "";
      draft = true;
    } catch {
      if (scope.isCurrent(token))
        pickerError =
          "Couldn’t load key permissions or APIs. Try opening the form again.";
    } finally {
      if (scope.settle(token)) picking = false;
    }
  }
  async function change(action: () => Promise<unknown>, question?: string) {
    if (busy || loading || (question && !confirm(question))) return;
    busy = true;
    error = "";
    try {
      const result = await action();
      if (scope.disposed) return;
      if (result && typeof result === "object") {
        if ("secret" in result && typeof result.secret === "string")
          secret = result.secret;
        if (
          "signingSecret" in result &&
          typeof result.signingSecret === "string"
        )
          secret = result.signingSecret;
      }
      draft = false;
      key = undefined;
      review = undefined;
      name = "";
      grants = [];
      request = "";
      grant = "";
    } catch (e) {
      error = isUncertainError(e)
        ? "The result is unknown. Check the list before trying again."
        : projectConsoleError(e).message;
    } finally {
      if (!scope.disposed) await load();
      busy = false;
    }
  }
  function saveKey() {
    const input = {
      serviceAccountId: owner || undefined,
      approvals: grants,
      apis: key?.apis ?? [
        { apiId, generation: selected?.generation ?? BigInt(generation) },
      ],
      idempotencyKey: idempotency(),
    };
    const existing = key;
    void change(() =>
      existing
        ? client
            .httpKeysReapprove({
              ...input,
              keyId: existing.keyId,
              expectedRevision: existing.revision,
            })
            .orThrow()
        : client.httpKeysIssue({ ...input, name }).orThrow(),
    );
  }
  async function previewAccess(
    after?: apis.auth.HttpKeysPreviewOutput["next"],
  ) {
    busy = true;
    error = "";
    try {
      const input = apis.auth.API.actions["rpc:HttpKeys.Preview"].input.decode(
        JSON.parse(previewInput),
      );
      const review = {
        apiId: input.apiId,
        packageEvidence: input.packageEvidence,
        after,
      };
      const page = await client.httpKeysPreview(review).orThrow();
      if (!scope.disposed) {
        impact = { review, page };
        selections = [];
      }
    } catch (e) {
      error = projectConsoleError(e).message;
    } finally {
      busy = false;
    }
  }
  async function inspect() {
    busy = true;
    error = "";
    review = undefined;
    try {
      const input = apis.auth.API.actions["rpc:HttpApis.Review"].input.decode(
        JSON.parse(request),
      );
      const source = {
        apiId: input.apiId,
        packageEvidence: input.packageEvidence,
      };
      const value = await client.httpApisReview(source).orThrow();
      if (!scope.disposed) review = { request: source, value };
    } catch (e) {
      error = projectConsoleError(e).message;
    } finally {
      busy = false;
    }
  }
  $effect(() => {
    // Fetch when the first permitted tab appears or the selected tab changes.
    // Pagination and owner changes issue their own requests.
    if (tab) untrack(() => void load(true, true));
  });
  onDestroy(() => {
    ownerScope.dispose();
    scope.dispose();
  });
</script>

<section class="space-y-5">
  <PageToolbar
    title="HTTP access"
    description="Manage integrations that call APIs or receive events."
  />
  {#if secret}
    <div class="trellis-section space-y-3 p-5" role="status">
      <h2 class="font-semibold">Save this secret now</h2>
      <p>You won’t be able to view it again.</p>
      <div class="flex items-center gap-2">
        <code class="break-all">{secret}</code><CopyButton
          value={secret}
          label="Copy secret"
        />
      </div>
      <button class="btn btn-primary" onclick={() => (secret = "")}
        >I’ve saved it</button
      >
    </div>
  {/if}
  <fieldset class="space-y-5" disabled={busy || !!secret}>
    <div class="flex flex-wrap gap-2">
      {#each tabs as item (item.rpc)}
        <button
          class={[
            "btn btn-sm",
            item.name === tab ? "btn-primary" : "btn-ghost",
          ]}
          aria-pressed={item.name === tab}
          onclick={() => {
            if (tab === item.name) return;
            chosenTab = item.name;
            receiver = undefined;
            owner = "";
          }}>{item.name}</button
        >
      {/each}
    </div>
    {#if error}<Notice variant="error">{error}</Notice>{/if}
    {#if !tab || loading}<LoadingState label="Loading HTTP access" />
    {:else if draft}
      <form
        class="trellis-section max-w-2xl space-y-4 p-5"
        onsubmit={(e) => {
          e.preventDefault();
          if (tab === "Keys") saveKey();
          else if (tab === "Service accounts")
            void change(() =>
              client
                .serviceAccountsCreate({ name, idempotencyKey: idempotency() })
                .orThrow(),
            );
          else if (tab === "Outgoing webhooks")
            void change(
              () => {
                const input = apis.auth.API.actions[
                  "rpc:HttpHooks.Create"
                ].input.decode({
                  apiId,
                  generation,
                  revision: segment,
                  hook,
                  url,
                  filters: JSON.parse(filters),
                  issuerPem: issuer || undefined,
                  idempotencyKey: idempotency(),
                });
                return client.httpHooksCreate(input).orThrow();
              },
              "Allow all matching events to be sent to " + url + "?",
            );
          else if (selected)
            void change(
              () =>
                client
                  .httpMountsApply({
                    apiId,
                    generation: selected.generation,
                    revision: selected.revision,
                    segment,
                    origins: origins.split(/\s+/).filter(Boolean),
                    startsEnabled: true,
                    idempotencyKey: idempotency(),
                  })
                  .orThrow(),
              "Publish " + apiId + " at /api/" + segment + "?",
            );
          else if (review) {
            const input = {
              ...review.request,
              reviewDigest: review.value.reviewDigest,
              idempotencyKey: idempotency(),
            };
            const update = review.value.revision > 1n;
            void change(() =>
              update
                ? client.httpApisUpdate(input).orThrow()
                : client.httpApisInstall(input).orThrow(),
            );
          } else void inspect();
        }}
      >
        {#if tab === "Keys" || tab === "Service accounts"}
          {#if !key}<label class="fieldset"
              >Name<input
                class="input w-full"
                bind:value={name}
                required
              /></label
            >{/if}
          {#if tab === "Keys"}
            <h2 class="font-semibold">
              {key
                ? "Review " + key.name
                : "New key for " + (account?.name ?? "my account")}
            </h2>
            {#if key}{#each key.apis as api (api.apiId)}<code>{api.apiId}</code
                >{/each}
            {:else if installations.length}<label class="fieldset"
                >HTTP API<select
                  class="select w-full"
                  required
                  bind:value={apiId}
                  ><option value="">Choose an API</option
                  >{#each installations as api (api.apiId)}<option
                      value={api.apiId}>{api.apiId}</option
                    >{/each}</select
                ></label
              >
            {:else}{@render apiFields()}{/if}
            <p>
              Choose permissions. Webhook subscriptions continue after a key
              expires or is revoked.
            </p>
            {#each approvals as permission (permission.capabilityId)}
              <label class="flex items-start gap-3"
                ><input
                  type="checkbox"
                  class="checkbox checkbox-sm"
                  bind:group={grants}
                  value={permission}
                />{permission.grants}</label
              >
            {/each}
          {/if}
        {:else if tab === "Outgoing webhooks"}
          {@render apiFields()}
          <label class="fieldset"
            >Published revision<input
              class="input"
              required
              pattern="[1-9][0-9]*"
              bind:value={segment}
            /></label
          >
          <label class="fieldset"
            >System hook<input
              class="input w-full"
              required
              bind:value={hook}
            /></label
          >
          <label class="fieldset"
            >Destination URL<input
              class="input w-full"
              type="url"
              required
              bind:value={url}
            /></label
          >
          <label class="fieldset"
            >Parameter filters (JSON)<textarea
              class="textarea w-full"
              bind:value={filters}
            ></textarea></label
          >
          <label class="fieldset"
            >Private issuer certificate (optional PEM)<textarea
              class="textarea w-full"
              bind:value={issuer}
            ></textarea></label
          >
        {:else if selected}
          <h2 class="font-semibold">Publish {apiId}</h2>
          <label class="fieldset"
            >Path after /api/<input
              class="input w-full"
              required
              bind:value={segment}
            /></label
          >
          <label class="fieldset"
            >Allowed browser origins (one per line)<textarea
              class="textarea w-full"
              bind:value={origins}
            ></textarea></label
          >
        {:else if review}
          <h2 class="font-semibold">{review.value.apiId}</h2>
          {#each review.value.targets as target (target)}<code
              class="block break-all">{target}</code
            >{/each}
          {#each review.value.changes as issue (issue)}<Notice variant="warning"
              >{issue}</Notice
            >{/each}
          <details>
            <summary>OpenAPI</summary>
            <pre class="overflow-auto">{JSON.stringify(
                review.value.openapi,
                null,
                2,
              )}</pre>
          </details>
        {:else}
          <label class="fieldset"
            >HTTP API review request (JSON)<textarea
              class="textarea h-40 w-full"
              required
              bind:value={request}
            ></textarea></label
          >
        {/if}
        <div class="flex gap-2">
          <button
            class="btn btn-primary"
            disabled={!!review?.value.changes.length}
            >{tab === "Published APIs"
              ? selected
                ? "Publish"
                : review
                  ? "Accept"
                  : "Review"
              : tab === "Keys"
                ? key
                  ? "Reapprove"
                  : "Issue key"
                : "Create"}</button
          >
          <button
            type="button"
            class="btn btn-ghost"
            onclick={() => {
              draft = false;
              key = undefined;
              review = undefined;
            }}>Cancel</button
          >
        </div>
      </form>
    {:else}
      {#if tab === "Keys" && canPerform(auth.authority, "httpKeysPreview")}
        <details class="mb-4">
          <summary class="cursor-pointer font-medium"
            >Review service account access before an upgrade</summary
          >
          {#if impact}
            {@const current = impact}
            <p>
              Selected approvals apply only when this package is accepted. Other
              affected integrations will lose access.
            </p>
            {#each current.page.records as record (record.selection)}
              <label class="flex gap-3 py-3">
                <input
                  type="checkbox"
                  class="checkbox"
                  bind:group={selections}
                  value={record.selection}
                />
                <span>
                  <code>{record.ownerId} / {record.recordId}</code><br />
                  {record.capabilityId}<br />Current permission — {record.approved}<br
                  />Proposed permission — {record.proposed}
                </span>
              </label>
            {:else}
              <p>This package changes no current service account approvals.</p>
            {/each}
            <button
              class="btn btn-primary"
              disabled={busy || !selections.length}
              onclick={() =>
                void change(async () => {
                  await client
                    .httpKeysStage({
                      review: current.review,
                      selections,
                      idempotencyKey: idempotency(),
                    })
                    .orThrow();
                  impact = undefined;
                  selections = [];
                })}>Approve selected access</button
            >
            {#if current.page.next}
              <button
                class="btn"
                disabled={busy || selections.length > 0}
                onclick={() => void previewAccess(current.page.next)}
                >Next</button
              >
            {/if}
            <button class="btn btn-ghost" onclick={() => (impact = undefined)}
              >Close review</button
            >
          {:else}
            <label class="fieldset"
              >Native API ID and package evidence (JSON)
              <textarea class="textarea h-28 w-full" bind:value={previewInput}
              ></textarea>
            </label>
            <button
              class="btn"
              disabled={busy || !previewInput}
              onclick={() => void previewAccess()}>Review changes</button
            >
          {/if}
        </details>
      {/if}
      {#if tab === "Keys"}
        {#if ownerError}<Notice variant="warning">{ownerError}</Notice>{/if}
        {#if pickerError}<Notice variant="warning">{pickerError}</Notice>{/if}
        {#if picking}<LoadingState label="Loading key permissions" />{/if}
      {/if}
      <div class="flex flex-wrap items-center gap-3">
        {#if tab === "Keys" && (owners.length || owner)}
          <select
            aria-label="Key owner"
            class="select w-full sm:max-w-xs"
            bind:value={owner}
            onchange={() => void load(true)}
          >
            <option value="">My account</option>{#if owner && !account}<option
                value={owner}>Unavailable account</option
              >{/if}{#each owners as a (a.accountId)}<option value={a.accountId}
                >{a.name}</option
              >{/each}
          </select>
        {/if}
        {#if receiver}
          <button
            class="btn btn-ghost"
            onclick={() => {
              receiver = undefined;
              void load(true);
            }}>Back to webhooks</button
          >
          <h2 class="font-semibold">{receiver.hook}</h2>
        {:else}
          <button
            class="btn btn-primary"
            disabled={picking || (!!owner && !account?.enabled)}
            onclick={() => {
              if (tab === "Keys") return void openKey();
              apiId = "";
              segment = "";
              name = "";
              origins = "";
              grants = [];
              draft = true;
            }}
            >{tab === "Keys"
              ? "New key"
              : tab === "Service accounts"
                ? "New service account"
                : tab === "Published APIs"
                  ? "Review API"
                  : "New system webhook"}</button
          >
        {/if}
        <button class="btn btn-ghost" onclick={() => void load(false, true)}
          >Refresh</button
        >
      </div>
      <div class="trellis-section divide-y divide-base-300">
        {#if tab === "Keys"}
          {#each keys as item (item.keyId)}
            {@const args = {
              keyId: item.keyId,
              expectedRevision: item.revision,
              serviceAccountId: owner || undefined,
            }}
            <details class="p-4">
              <summary
                >{item.name} · {item.revoked
                  ? "Revoked"
                  : item.pendingImport
                    ? "Needs reapproval"
                    : "Active"}</summary
              >
              <code>{item.keyId}</code>
              {#if item.subscriptions.length}
                <p>These subscriptions continue after revocation.</p>
                {#each item.subscriptions as subscription (subscription)}
                  <code>{subscription}</code><CopyButton value={subscription} />
                {/each}
              {/if}
              {#each item.apis as api (api.apiId)}<p>{api.apiId}</p>{/each}
              {#each item.approvals as a (a.capabilityId)}<p>
                  {a.grants}
                </p>{/each}
              {#if !item.revoked}<div class="mt-3 flex flex-wrap gap-2">
                  <button
                    class="btn btn-outline btn-sm"
                    disabled={picking}
                    onclick={() => void openKey(item)}>Review access</button
                  >
                  <button
                    class="btn btn-outline btn-sm"
                    onclick={() =>
                      change(
                        () =>
                          client
                            .httpKeysRotate({
                              ...args,
                              overlapSeconds: 0,
                              idempotencyKey: idempotency(),
                            })
                            .orThrow(),
                        "Replace " + item.name + " immediately?",
                      )}>Rotate</button
                  >
                  <button
                    class="btn btn-error btn-sm"
                    onclick={() =>
                      change(
                        () =>
                          client
                            .httpKeysRevoke({
                              ...args,
                              idempotencyKey: idempotency(),
                            })
                            .orThrow(),
                        "Revoke " +
                          item.name +
                          "? Existing webhook subscriptions will continue.",
                      )}>Revoke</button
                  >
                </div>{/if}
            </details>
          {:else}<p class="p-5">No keys for this account.</p>{/each}
        {:else if tab === "Service accounts"}
          {#each accounts as a (a.accountId)}
            <details class="space-y-3 p-4">
              <summary>{a.name} · {a.enabled ? "Enabled" : "Disabled"}</summary>
              <code>{a.accountId}</code><CopyButton value={a.accountId} />
              <button
                class={["btn btn-sm", a.enabled ? "btn-error" : "btn-outline"]}
                onclick={() =>
                  change(
                    () =>
                      client
                        .serviceAccountsSetEnabled({
                          accountId: a.accountId,
                          expectedRevision: a.revision,
                          enabled: !a.enabled,
                          idempotencyKey: idempotency(),
                        })
                        .orThrow(),
                    (a.enabled ? "Disable " : "Enable ") + a.name + "?",
                  )}>{a.enabled ? "Disable" : "Enable"}</button
              >
              <form
                class="flex flex-wrap items-end gap-2"
                onsubmit={(e) => {
                  e.preventDefault();
                  void change(
                    () =>
                      client
                        .capabilityGrantsGrant({
                          principalId: a.accountId,
                          capabilityId: grant,
                          expectedRevision: 0n,
                          idempotencyKey: idempotency(),
                        })
                        .orThrow(),
                    "Grant " + grant + " to " + a.name + "?",
                  );
                }}
              >
                <label class="fieldset"
                  >Capability ID<input
                    required
                    class="input"
                    bind:value={grant}
                  /></label
                >
                <button class="btn btn-outline">Grant permission</button>
              </form>
            </details>
          {:else}<p class="p-5">No service accounts.</p>{/each}
        {:else if tab === "Published APIs"}
          {#each installations as api (api.apiId)}
            <details class="space-y-3 p-4">
              <summary><code>{api.apiId}</code></summary>
              <p>
                Generation {api.generation.toString()} · Revision {api.revision.toString()}
              </p>
              {#each api.mounts as mount (mount.mountId)}
                <div class="flex flex-wrap items-center gap-2">
                  <code>/api/{mount.segment}</code>
                  <span class="badge badge-soft"
                    >{mount.enabled ? "Published" : "Disabled"}</span
                  >
                  <button
                    class="btn btn-outline btn-sm"
                    onclick={() =>
                      change(
                        () =>
                          client
                            .httpMountsApply({
                              apiId: api.apiId,
                              generation: api.generation,
                              revision: api.revision,
                              segment: mount.segment,
                              origins: mount.origins,
                              startsEnabled: true,
                              mountId: mount.mountId,
                              expectedVersion: mount.version,
                              idempotencyKey: idempotency(),
                            })
                            .orThrow(),
                        "Publish the latest revision at /api/" +
                          mount.segment +
                          "?",
                      )}>Publish latest</button
                  >
                  {#if mount.enabled}<button
                      class="btn btn-error btn-sm"
                      onclick={() =>
                        change(
                          () =>
                            client
                              .httpMountsDisable({
                                mountId: mount.mountId,
                                expectedVersion: mount.version,
                                idempotencyKey: idempotency(),
                              })
                              .orThrow(),
                          "Disable /api/" + mount.segment + "?",
                        )}>Disable</button
                    >{/if}
                </div>
              {/each}
              <button
                class="btn btn-outline btn-sm"
                onclick={() => {
                  apiId = api.apiId;
                  segment = "";
                  origins = "";
                  draft = true;
                }}>Publish a path</button
              >
              <button
                class="btn btn-error btn-sm"
                onclick={() =>
                  change(
                    () =>
                      client
                        .httpApisRetire({
                          apiId: api.apiId,
                          generation: api.generation,
                          revision: api.revision,
                          idempotencyKey: idempotency(),
                        })
                        .orThrow(),
                    "Retire " + api.apiId + "?",
                  )}>Retire</button
              >
            </details>
          {:else}<p class="p-5">No HTTP APIs installed.</p>{/each}
        {:else if receiver}
          {#each deliveries as d (d.deliveryId)}
            <div class="flex flex-wrap items-center gap-3 p-4">
              <span>{d.state} · {d.attempts} attempts</span><code
                >{d.deliveryId}</code
              >
              {#if d.state === "dead"}<button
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
                >{h.hook} · {h.active ? "Enabled" : "Inactive"} · {h.pending.toString()}
                pending · {h.failed.toString()} failed</summary
              >
              <p class="break-all">{h.url}</p>
              <code>{h.subscriptionId}</code>
              <button
                class="btn btn-outline btn-sm"
                onclick={() => {
                  receiver = h;
                  void load(true);
                }}>View deliveries</button
              >
              {#if h.possibleGap}<Notice variant="warning"
                  >Some events may have expired before delivery.</Notice
                >{/if}
              {#if h.suspended && !h.customer && !h.disabled}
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
              {#if h.active && !h.customer}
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
                disabled={h.disabled}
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
      {#if history.length || next}<div class="flex gap-2">
          <button
            class="btn btn-outline"
            disabled={!history.length}
            onclick={() => {
              cursor = history.pop();
              void load();
            }}>Previous</button
          ><button
            class="btn btn-outline"
            disabled={!next}
            onclick={() => {
              history.push(cursor);
              cursor = next;
              void load();
            }}>Next</button
          >
        </div>{/if}
    {/if}
  </fieldset>
</section>
{#snippet apiFields()}
  <label class="fieldset"
    >HTTP API ID<input
      class="input w-full"
      required
      bind:value={apiId}
    /></label
  >
  <label class="fieldset"
    >Installation generation<input
      class="input"
      pattern="[1-9][0-9]*"
      required
      bind:value={generation}
    /></label
  >
{/snippet}
