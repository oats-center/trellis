<script lang="ts">
  import { onMount } from "svelte";
  import { page } from "$app/state";
  import { goto } from "$app/navigation";
  import { apis } from "$lib/trellis-apis";
  import { getTrellis } from "$lib/trellis";
  import { resolve } from "$lib/console_paths";
  import { getConsoleAuthority } from "$lib/console/authority.svelte.ts";
  import { canPerform } from "$lib/console/operations.ts";
  import { RequestScope } from "$lib/console/request_scope.ts";
  import { isUncertainError } from "$lib/console/mutation.ts";
  import { projectConsoleError } from "$lib/console/display_value.ts";
  import ConnectedApps from "$lib/components/ConnectedApps.svelte";
  import DataTable from "$lib/components/DataTable.svelte";
  import EmptyState from "$lib/components/EmptyState.svelte";
  import Icon from "$lib/components/Icon.svelte";
  import Pager from "$lib/components/Pager.svelte";
  import StatusBadge from "$lib/components/StatusBadge.svelte";
  import PermissionGroups from "$lib/components/PermissionGroups.svelte";
  import { traverseAll } from "$lib/console/paging.ts";
  import Notice from "$lib/components/Notice.svelte";
  import PageToolbar from "$lib/components/PageToolbar.svelte";
  import ParticipantSettings from "$lib/components/ParticipantSettings.svelte";
  import LoadingState from "$lib/components/LoadingState.svelte";
  import { newId } from "@oatscenter/trellis";

  type Client = apis.auth.OAuthClientsGetOutput["client"];
  type AppsTab = "registered" | "grants";
  const trellis = getTrellis();
  const authority = getConsoleAuthority();
  const scope = new RequestScope("oauth-clients");
  const canViewGrants = $derived(
    canPerform(authority.authority, "delegationsList"),
  );
  const activeTab = $derived<AppsTab>(
    page.url.searchParams.get("tab") === "grants" && canViewGrants
      ? "grants"
      : "registered",
  );
  function selectTab(nextTab: AppsTab): void {
    const url = new URL(page.url);
    if (nextTab === "grants") url.searchParams.set("tab", "grants");
    else url.searchParams.delete("tab");
    void goto(url.pathname + url.search, {
      replaceState: true,
      noScroll: true,
      keepFocus: true,
    });
  }
  let clients = $state.raw<Client[]>([]);
  let cursor = $state<string | undefined>();
  let next = $state<string | undefined>();
  let history = $state<(string | undefined)[]>([]);
  let loading = $state(true);
  let saving = $state(false);
  let error = $state<string | null>(null);
  let notice = $state<string | null>(null);
  let editing = $state(false);
  let selected = $state.raw<Client | null>(null);
  let clientId = $state("");
  let title = $state("");
  let description = $state("");
  let kind = $state("browser");
  let development = $state(false);
  let redirects = $state<string[]>([""]);
  let implied = $state<string[]>([]);
  let passwordSignUp = $state(false);
  let providerSignUp = $state(false);
  let catalog = $state.raw<apis.auth.CapabilitiesListOutput["items"]>([]);
  // What this Trellis allows; unknown when the viewer can't read it.
  let signIn = $state.raw<apis.auth.SignInSettingsGetOutput["settings"] | null>(
    null,
  );
  // Whether any OIDC provider is on; unknown when the viewer can't list them.
  let oidcOn = $state<boolean | undefined>(undefined);
  const web = $derived(kind === "browser");
  // The form as it would be saved, compared with what was last loaded or
  // saved, so the page can say whether its changes are saved.
  const draft = $derived(
    JSON.stringify([
      title.trim(),
      description,
      kind,
      development,
      redirects.map((uri) => uri.trim()).filter(Boolean),
      [...implied].sort(),
      passwordSignUp,
      providerSignUp,
    ]),
  );
  let baseline = $state("");
  let justSaved = $state(false);
  const unsaved = $derived(selected === null || draft !== baseline);

  async function loadSignIn(): Promise<void> {
    if (canPerform(authority.authority, "oidcProvidersList"))
      oidcOn = (
        await traverseAll(async (page) => {
          const response = await trellis.oidcProvidersList({ page }).orThrow();
          return { items: response.items, cursor: response.page.nextCursor };
        })
      ).items.some((provider) => provider.enabled);
    if (!canPerform(authority.authority, "signInSettingsGet")) return;
    signIn = (await trellis.signInSettingsGet({}).orThrow()).settings;
  }

  async function loadCatalog(): Promise<void> {
    const result = await traverseAll(async (page) => {
      const response = await trellis.capabilitiesList({ page }).orThrow();
      return { items: response.items, cursor: response.page.nextCursor };
    });
    catalog = [...result.items];
  }

  async function load(): Promise<void> {
    const token = scope.begin();
    loading = true;
    try {
      const response = await trellis
        .oAuthClientsList({ page: { cursor, limit: 50 } })
        .orThrow();
      if (!scope.isCurrent(token)) return;
      clients = response.items;
      next = response.page.nextCursor;
    } catch (cause) {
      if (scope.isCurrent(token)) error = projectConsoleError(cause).message;
    } finally {
      if (scope.settle(token)) loading = false;
    }
  }

  function edit(client: Client | null): void {
    selected = client;
    clientId = client?.clientId ?? "";
    title = client?.title ?? "";
    description = client?.description ?? "";
    kind = client?.kind ?? "browser";
    development = client?.development ?? false;
    redirects = client?.redirectUris.length ? [...client.redirectUris] : [""];
    implied = [...(client?.impliedConsent ?? [])];
    passwordSignUp = client?.signUp.password ?? false;
    providerSignUp = client?.signUp.providers ?? false;
    baseline = draft;
    justSaved = false;
    editing = true;
    error = null;
    notice = null;
  }

  async function mutate(
    operation: "put" | "disable" | "enable" | "delete",
  ): Promise<void> {
    if (saving) return;
    error = null;
    notice = null;
    saving = true;
    const token = scope.begin();
    try {
      const identity = {
        clientId,
        expectedRevision: selected?.revision ?? 0n,
        idempotencyKey: newId("idempotencyKey"),
      };
      if (operation === "put") {
        const input = apis.auth.API.actions[
          "rpc:OAuthClients.Put"
        ].input.decode({
          ...identity,
          expectedRevision: identity.expectedRevision.toString(),
          title: title.trim(),
          description,
          kind,
          // Native apps sign in with a code, and only web apps skip asking.
          redirectUris: web
            ? redirects.map((uri) => uri.trim()).filter(Boolean)
            : [],
          development: web && development,
          impliedConsent: web ? implied : [],
        });
        let { client } = await trellis.oAuthClientsPut(input).orThrow();
        // Sign-up has its own setting, so re-registering never changes it.
        if (
          client.signUp.password !== passwordSignUp ||
          client.signUp.providers !== providerSignUp
        )
          ({ client } = await trellis
            .oAuthClientsSignUpUpdate({
              clientId,
              signUp: { password: passwordSignUp, providers: providerSignUp },
              expectedRevision: client.revision,
              idempotencyKey: newId("idempotencyKey"),
            })
            .orThrow());
        if (!scope.isCurrent(token)) return;
        // The form now shows what Trellis saved, and says so beside Save.
        edit(client);
        justSaved = true;
      } else if (operation === "enable") {
        if (!selected) return;
        await trellis.oAuthClientsEnable(identity).orThrow();
        if (!scope.isCurrent(token)) return;
        editing = false;
      } else {
        if (
          !selected ||
          !window.confirm(
            `${operation === "disable" ? "Turn off" : "Delete"} ${title || identity.clientId}?`,
          )
        )
          return;
        if (operation === "disable")
          await trellis.oAuthClientsDisable(identity).orThrow();
        else await trellis.oAuthClientsDelete(identity).orThrow();
        if (!scope.isCurrent(token)) return;
        editing = false;
      }
      notice =
        operation === "put"
          ? null
          : operation === "disable"
            ? "App turned off."
            : operation === "enable"
              ? "App turned on."
              : "App deleted.";
      await load();
    } catch (cause) {
      if (!scope.isCurrent(token)) return;
      const uncertain = isUncertainError(cause);
      error = uncertain
        ? "We couldn't confirm the change. Reload before trying again."
        : projectConsoleError(cause).message;
      if (uncertain) return;
      // A refusal means the app changed since it was read; show the apps as
      // they are now. The form keeps what was typed and the revision it was
      // made from, so saving it again can't undo the other change.
      await load();
    } finally {
      saving = false;
    }
  }

  onMount(() => {
    void load();
    void loadCatalog().catch(() => {});
    void loadSignIn().catch(() => {});
    return () => scope.dispose();
  });
</script>

<section class="space-y-5">
  <PageToolbar
    title="Apps"
    description="Registered OAuth apps and active user grants."
  >
    {#snippet actions()}
      {#if activeTab === "registered" && canPerform(authority.authority, "oAuthClientsPut")}<button
          class="btn btn-primary"
          disabled={saving}
          onclick={() => edit(null)}
          ><Icon name="plus" size={18} />New app</button
        >{/if}
    {/snippet}
  </PageToolbar>

  {#if canViewGrants}
    <div
      role="tablist"
      aria-label="Apps sections"
      class="tabs tabs-border border-b border-base-300"
    >
      <button
        type="button"
        role="tab"
        class={["tab gap-2", activeTab === "registered" && "tab-active"]}
        aria-selected={activeTab === "registered"}
        onclick={() => selectTab("registered")}
      >
        <span>Registered apps</span>
        {#if !loading}
          <span class="badge badge-sm badge-ghost">{clients.length}</span>
        {/if}
      </button>
      <button
        type="button"
        role="tab"
        class={["tab gap-2", activeTab === "grants" && "tab-active"]}
        aria-selected={activeTab === "grants"}
        onclick={() => selectTab("grants")}
      >
        <span>Active grants</span>
      </button>
    </div>
  {/if}

  {#if activeTab === "grants"}
    <ConnectedApps embedded />
  {:else}
    {#if error}<Notice variant="error">{error}</Notice>{/if}
    {#if notice}<Notice variant="success">{notice}</Notice>{/if}

    <div
      class={[
        "grid gap-4",
        editing && "xl:grid-cols-[minmax(0,2fr)_minmax(0,3fr)]",
      ]}
    >
      <div class="trellis-section min-w-0">
        {#if loading}<LoadingState
            label="Loading apps"
          />{:else if !clients.length}
          <EmptyState
            class="m-4"
            title="No apps yet"
            description="Register an app so users can sign in to it."
          />
        {:else}
          <DataTable>
            <thead>
              <tr>
                <th class="trellis-primary">App</th>
                <th class="hidden sm:table-cell">Type</th>
                <th><span class="max-sm:sr-only">Status</span></th>
                <th><span class="sr-only">Actions</span></th>
              </tr>
            </thead>
            <tbody>
              {#each clients as client (client.clientId)}
                {@const kind = `${client.kind === "native" ? "Native app" : "Web app"}${client.development ? " · local development" : ""}`}
                <tr
                  class={selected?.clientId === client.clientId && editing
                    ? "bg-primary/10"
                    : ""}
                >
                  <td class="trellis-primary">
                    <div class="flex items-center gap-3">
                      <span
                        class="grid h-9 w-9 shrink-0 max-sm:hidden place-items-center rounded-field bg-primary text-sm font-semibold text-primary-content"
                        aria-hidden="true"
                        >{client.title.charAt(0).toUpperCase()}</span
                      >
                      <span class="min-w-0">
                        <span class="block font-medium">{client.title}</span>
                        <span class="block text-xs text-base-content/60"
                          >{client.clientId}</span
                        >
                        <span
                          class="block text-xs text-base-content/60 sm:hidden"
                          >{kind}</span
                        >
                      </span>
                    </div>
                  </td>
                  <td class="hidden text-base-content/75 sm:table-cell"
                    >{kind}</td
                  >
                  <td>
                    <StatusBadge
                      compact
                      label={client.enabled ? "Active" : "Disabled"}
                      status={client.enabled ? "healthy" : "offline"}
                    />
                  </td>
                  <td class="text-right">
                    <button
                      class="btn btn-ghost btn-sm"
                      disabled={saving}
                      onclick={() => edit(client)}>Edit</button
                    >
                  </td>
                </tr>
              {/each}
            </tbody>
          </DataTable>
          {#if history.length || next}
            <Pager
              summary={`Showing ${clients.length} apps on this page`}
              canPrevious={history.length > 0}
              canNext={!!next}
              busy={loading || saving}
              onPrevious={() => {
                cursor = history.at(-1);
                history = history.slice(0, -1);
                void load();
              }}
              onNext={() => {
                history = [...history, cursor];
                cursor = next;
                void load();
              }}
            />
          {/if}
        {/if}
      </div>

      {#if editing}
        <form
          class="trellis-section space-y-4 p-5"
          onsubmit={(event) => {
            event.preventDefault();
            void mutate("put");
          }}
        >
          <div class="flex items-center justify-between">
            <h2 class="text-lg font-semibold">
              {selected ? selected.title : "New app"}
            </h2>
            <button
              type="button"
              class="btn btn-ghost btn-sm btn-square"
              aria-label="Close"
              disabled={saving}
              onclick={() => (editing = false)}
              ><Icon name="close" size={16} /></button
            >
          </div>
          <fieldset class="space-y-6" disabled={saving}>
            <div class="space-y-4">
              <label class="trellis-field"
                ><span class="trellis-field-label">Name</span><input
                  class="input w-full"
                  bind:value={title}
                  required
                /></label
              >
              <label class="trellis-field"
                ><span class="trellis-field-label">Description</span><textarea
                  class="textarea w-full"
                  rows="2"
                  bind:value={description}
                ></textarea></label
              >
              {#if selected}
                <div class="trellis-field">
                  <span class="trellis-field-label">App ID</span>
                  <code class="text-sm">{clientId}</code>
                </div>
              {:else}
                <label class="trellis-field"
                  ><span class="trellis-field-label">App ID</span><input
                    class="input w-full font-mono"
                    bind:value={clientId}
                    required
                  /><span class="trellis-field-help"
                    >The app uses this to identify itself. It can't change
                    later.</span
                  ></label
                >
              {/if}
            </div>

            <div class="space-y-3 border-t border-base-300 pt-5">
              <h3 class="font-semibold">How it signs in</h3>
              <div class="grid gap-2 sm:grid-cols-2" role="radiogroup">
                {#each [{ value: "browser", label: "Web app", help: "Runs in a browser and returns to a web address." }, { value: "native", label: "Native app", help: "Runs on a computer or device and signs in with a code." }] as option (option.value)}
                  <label
                    class={[
                      "flex cursor-pointer gap-3 rounded-box border p-3",
                      kind === option.value
                        ? "border-primary bg-primary/5"
                        : "border-base-300",
                    ]}
                    ><input
                      type="radio"
                      class="radio radio-sm mt-0.5"
                      name="kind"
                      value={option.value}
                      bind:group={kind}
                      disabled={selected !== null}
                    /><span
                      ><span class="block font-medium">{option.label}</span
                      ><span class="block text-sm text-base-content/60"
                        >{option.help}</span
                      ></span
                    ></label
                  >
                {/each}
              </div>
              {#if web}
                <div class="trellis-field">
                  <span class="trellis-field-label">Return addresses</span>
                  <span class="trellis-field-help"
                    >Where users come back to after signing in.</span
                  >
                  {#each redirects as _, index (index)}
                    <div class="flex gap-2">
                      <input
                        class="input w-full font-mono text-sm"
                        type="url"
                        aria-label={`Return address ${index + 1}`}
                        placeholder="https://app.example.com/callback"
                        bind:value={redirects[index]}
                      />
                      {#if redirects.length > 1}<button
                          type="button"
                          class="btn btn-ghost btn-square"
                          aria-label={`Remove return address ${index + 1}`}
                          onclick={() =>
                            (redirects = redirects.filter(
                              (_, i) => i !== index,
                            ))}><Icon name="close" size={16} /></button
                        >{/if}
                    </div>
                  {/each}
                  <button
                    type="button"
                    class="btn btn-ghost btn-sm self-start"
                    onclick={() => (redirects = [...redirects, ""])}
                    ><Icon name="plus" size={16} />Add address</button
                  >
                </div>
                <label class="flex items-start gap-3"
                  ><input
                    class="toggle toggle-sm mt-0.5"
                    type="checkbox"
                    bind:checked={development}
                  /><span
                    ><span class="block">Local development</span><span
                      class="block text-sm text-base-content/60"
                      >Allows http://localhost return addresses.</span
                    ></span
                  ></label
                >
              {/if}
            </div>

            {#if web}
              <div class="space-y-3 border-t border-base-300 pt-5">
                <div>
                  <h3 class="font-semibold">Allowed without asking</h3>
                  <p class="text-sm text-base-content/60">
                    Users who hold these aren't asked to approve them. When this
                    covers everything the app asks for, signing in asks nothing.
                  </p>
                </div>
                <PermissionGroups
                  capabilities={catalog}
                  bind:selected={implied}
                />
              </div>
            {/if}

            {#if canPerform(authority.authority, "oAuthClientsSignUpUpdate")}
              <div class="space-y-3 border-t border-base-300 pt-5">
                <div>
                  <h3 class="font-semibold">Creating accounts</h3>
                  <p class="text-sm text-base-content/60">
                    New accounts get the roles marked for new users.
                  </p>
                </div>
                {#each [{ label: "With a username and password", allowed: signIn?.localSignUp, off: "Account creation is turned off for this Trellis." }, { label: "With an OIDC sign-in", allowed: oidcOn, off: "No OIDC provider is on for this Trellis." }] as option, index (option.label)}
                  <label class="flex items-start gap-3"
                    >{#if index === 0}<input
                        class="toggle toggle-sm mt-0.5"
                        type="checkbox"
                        disabled={option.allowed === false}
                        bind:checked={passwordSignUp}
                      />{:else}<input
                        class="toggle toggle-sm mt-0.5"
                        type="checkbox"
                        disabled={option.allowed === false}
                        bind:checked={providerSignUp}
                      />{/if}<span
                      ><span class="block">{option.label}</span
                      >{#if option.allowed === false}<span
                          class="block text-sm text-base-content/60"
                          >{option.off}
                          <a class="link" href={resolve("/admin/sign-in")}
                            >Sign-in</a
                          ></span
                        >{/if}</span
                    ></label
                  >
                {/each}
              </div>
            {/if}
          </fieldset>
          <div
            class="flex flex-wrap justify-between gap-2 border-t border-base-300 pt-4"
          >
            <div class="flex gap-2">
              {#if selected?.enabled && canPerform(authority.authority, "oAuthClientsDisable")}<button
                  type="button"
                  class="btn btn-outline"
                  disabled={saving}
                  onclick={() => void mutate("disable")}>Turn off</button
                >{/if}
              {#if selected && !selected.enabled && canPerform(authority.authority, "oAuthClientsEnable")}<button
                  type="button"
                  class="btn btn-outline"
                  disabled={saving}
                  onclick={() => void mutate("enable")}>Turn on</button
                >{/if}
              {#if selected && canPerform(authority.authority, "oAuthClientsDelete")}<button
                  type="button"
                  class="btn btn-outline btn-error"
                  disabled={saving}
                  onclick={() => void mutate("delete")}>Delete app</button
                >{/if}
            </div>
            {#if canPerform(authority.authority, "oAuthClientsPut")}<div
                class="flex items-center gap-3"
              >
                <span class="text-sm" role="status"
                  >{#if saving}Saving…{:else if justSaved && !unsaved}<span
                      class="inline-flex items-center gap-1 text-success"
                      ><Icon name="check" size={16} />App saved.</span
                    >{:else if selected && unsaved}<span
                      class="text-base-content/60">Unsaved changes</span
                    >{/if}</span
                >
                <button class="btn btn-primary" disabled={saving}
                  >Save app</button
                >
              </div>{/if}
          </div>
        </form>
        {#if selected && canPerform(authority.authority, "configGet")}<ParticipantSettings
            clientId={selected.clientId}
          />{/if}
      {/if}
    </div>
  {/if}
</section>
