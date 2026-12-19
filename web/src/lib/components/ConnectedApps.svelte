<script lang="ts">
  import { capabilityArea } from "$lib/console/capability_areas.ts";
  import type { apis } from "$lib/trellis-apis";
  import { onMount } from "svelte";
  import { isErr } from "@oatscenter/result";
  import { getTrellis } from "$lib/trellis";
  import { getConsoleAuthority } from "$lib/console/authority.svelte.ts";
  import { traverseAll } from "$lib/console/paging.ts";
  import { RequestScope } from "$lib/console/request_scope.ts";
  import { projectConsoleError } from "$lib/console/display_value.ts";
  import ActionMenu from "$lib/components/ActionMenu.svelte";
  import DataTable from "$lib/components/DataTable.svelte";
  import EmptyState from "$lib/components/EmptyState.svelte";
  import Icon from "$lib/components/Icon.svelte";
  import LoadingState from "$lib/components/LoadingState.svelte";
  import Notice from "$lib/components/Notice.svelte";
  import PageToolbar from "$lib/components/PageToolbar.svelte";
  import { humanizeName } from "$lib/format";
  import { canPerform } from "$lib/console/operations.ts";
  import { getNotifications } from "$lib/notifications.svelte";
  import ConfirmationModal from "$lib/components/ConfirmationModal.svelte";
  import { newId } from "@oatscenter/trellis";

  type Delegation = apis.auth.DelegationsListOutput["items"][number];
  type Capability = apis.auth.CapabilitiesListOutput["items"][number];
  /** One person's use of one app: every live sign-in it holds for them. */
  type Connection = {
    key: string;
    principalId: string;
    clientId: string;
    origin: string | undefined;
    delegations: Delegation[];
  };

  // Own: the signed-in person's apps only, as anyone may see them.
  // Embedded: rendered inside a parent tab (e.g. Apps → Active grants) without its own page header.
  let { own = false, embedded = false }: { own?: boolean; embedded?: boolean } =
    $props();
  const trellis = getTrellis();
  const authority = getConsoleAuthority();
  const scope = new RequestScope("app-delegations");
  const notifications = getNotifications();
  let confirmationModal: ConfirmationModal | undefined = $state();
  let disconnecting = $state<string | null>(null);
  let loading = $state(true);
  let error = $state<string | null>(null);
  let search = $state("");
  let groupBy = $state<"none" | "person" | "app">("none");
  let open = $state<string | null>(null);
  let delegations = $state.raw<Delegation[]>([]);
  // Titles and groups make the allowed access readable; IDs are the fallback.
  let capabilities = $state.raw<Map<string, Capability>>(new Map());
  let userNames = $state.raw<Map<string, string>>(new Map());

  // Each sign-in is its own grant; people think of the app, so fold a
  // person's grants for one app into one row.
  const connections = $derived.by(() => {
    const byKey = new Map<string, Connection>();
    for (const entry of delegations) {
      const key = `${entry.principalId} ${entry.binding.clientId} ${entry.binding.origin ?? ""}`;
      const connection = byKey.get(key) ?? {
        key,
        principalId: entry.principalId,
        clientId: entry.binding.clientId,
        origin: entry.binding.origin,
        delegations: [],
      };
      connection.delegations.push(entry);
      byKey.set(key, connection);
    }
    return [...byKey.values()];
  });

  const visible = $derived(
    connections.filter((entry) =>
      `${appName(entry)} ${userNames.get(entry.principalId) ?? ""}`
        .toLowerCase()
        .includes(search.trim().toLowerCase()),
    ),
  );

  // Rows under a heading per person or app, in name order.
  const sections = $derived.by(() => {
    if (groupBy === "none") return [{ key: "", title: "", entries: visible }];
    const byKey = new Map<
      string,
      { key: string; title: string; entries: Connection[] }
    >();
    for (const entry of visible) {
      const key = groupBy === "person" ? entry.principalId : entry.clientId;
      const title =
        groupBy === "person"
          ? (userNames.get(entry.principalId) ?? "Unknown user")
          : appName(entry);
      const section = byKey.get(key) ?? { key, title, entries: [] };
      section.entries.push(entry);
      byKey.set(key, section);
    }
    return [...byKey.values()].sort((a, b) => a.title.localeCompare(b.title));
  });

  function appName(entry: Connection): string {
    return humanizeName(entry.clientId);
  }

  function host(origin: string | undefined): string {
    if (!origin) return "Native app";
    try {
      return new URL(origin).host;
    } catch {
      return origin;
    }
  }

  // Everything any of the app's sign-ins was allowed, once each.
  function allowed(entry: Connection): string[] {
    return [
      ...new Set(
        entry.delegations.flatMap((delegation) =>
          delegation.choices
            .filter((choice) => choice.decision === "approved")
            .map((choice) => choice.capability.capabilityId),
        ),
      ),
    ];
  }

  function groupedAccess(entry: Connection) {
    const byApi = new Map<
      string,
      { id: string; title: string; items: string[] }
    >();
    for (const id of allowed(entry)) {
      const role = capabilities.get(id);
      const api = role?.apiId ?? id.split(":")[0]!;
      const group = byApi.get(api) ?? {
        id: api,
        title: capabilityArea(id).api,
        items: [] as string[],
      };
      group.items.push(role?.title ?? capabilityArea(id).title);
      byApi.set(api, group);
    }
    return [...byApi.values()];
  }

  async function load(): Promise<void> {
    const token = scope.begin();
    loading = true;
    const result = await traverseAll(async (page) => {
      const response = await trellis
        .delegationsList(
          own && authority.profile
            ? { page, principalId: authority.profile.principalId }
            : { page },
        )
        .orThrow();
      return { items: response.items, cursor: response.page.nextCursor };
    });
    if (!scope.settle(token)) return;
    delegations = [...result.items];
    error = result.complete ? null : projectConsoleError(result.error).message;
    loading = false;
  }

  async function disconnect(entry: Connection): Promise<void> {
    if (disconnecting) return;
    const person = own
      ? "your account"
      : `${userNames.get(entry.principalId) ?? "this person"}'s account`;
    const confirmed = await confirmationModal?.confirm({
      title: `Disconnect ${appName(entry)}?`,
      message: `${appName(entry)} loses access to ${person} and every sign-in it holds is signed out.`,
      confirmLabel: "Disconnect",
    });
    if (!confirmed) return;
    disconnecting = entry.key;
    let failed = 0;
    for (const delegation of entry.delegations) {
      const result = await trellis
        .delegationsRevoke({
          delegationId: delegation.delegationId,
          expectedRevision: delegation.revision,
          idempotencyKey: newId("idempotencyKey"),
        })
        .take();
      if (isErr(result)) failed += 1;
    }
    disconnecting = null;
    if (failed)
      notifications.error(
        `${failed} of ${entry.delegations.length} sign-ins could not be signed out. Reload and try again.`,
        "Disconnect incomplete",
      );
    else
      notifications.success(`${appName(entry)} disconnected`, "Disconnected");
    await load();
  }

  async function loadNames(): Promise<void> {
    const [catalog, users] = await Promise.all([
      traverseAll(async (page) => {
        const response = await trellis.capabilitiesList({ page }).orThrow();
        return { items: response.items, cursor: response.page.nextCursor };
      }),
      own
        ? Promise.resolve({ items: [] })
        : traverseAll(async (page) => {
            const response = await trellis.usersList({ page }).orThrow();
            return { items: response.items, cursor: response.page.nextCursor };
          }),
    ]);
    capabilities = new Map(
      catalog.items.map((item) => [item.identity.capabilityId, item]),
    );
    userNames = new Map(
      users.items.map((user) => [user.principalId, user.displayName]),
    );
  }

  onMount(() => {
    void load();
    void loadNames().catch(() => {});
    return () => scope.dispose();
  });
</script>

{#snippet allowedAccess(
  entry: Connection,
  groups: ReturnType<typeof groupedAccess>,
)}
  {#if groups.length}
    <button
      type="button"
      class="text-left hover:underline"
      aria-expanded={open === entry.key}
      onclick={() => (open = open === entry.key ? null : entry.key)}
    >
      {groups
        .slice(0, 3)
        .map((group) => group.title)
        .join(", ")}{groups.length > 3 ? ` and ${groups.length - 3} more` : ""}
      <span class="text-base-content/55"
        >· {allowed(entry).length}
        {allowed(entry).length === 1 ? "role" : "roles"}</span
      >
    </button>
    {#if open === entry.key}
      <dl class="mt-3 space-y-2 text-sm">
        {#each groups as group (group.id)}
          <div>
            <dt class="font-medium">{group.title}</dt>
            <dd class="text-base-content/70">
              {group.items.join(", ")}
            </dd>
          </div>
        {/each}
      </dl>
    {/if}
  {:else}
    <span class="text-base-content/55">Only what it always needs</span>
  {/if}
{/snippet}

<section class="space-y-5">
  {#if !embedded}
    <PageToolbar
      title={own ? "Your apps" : "Connected apps"}
      description={own
        ? "Apps you have allowed to use your account."
        : "Apps users have allowed to use their account."}
    />
  {/if}
  {#if error}<Notice variant="warning">{error}</Notice>{/if}

  <div class="trellis-section">
    <div class="flex flex-wrap items-center gap-3 p-4">
      <label class="input flex w-full max-w-md items-center gap-2 bg-base-100">
        <Icon name="search" size={16} class="text-base-content/50" />
        <input
          class="grow"
          bind:value={search}
          placeholder={own ? "Search your apps" : "Search by app or person"}
          aria-label="Search connected apps"
        />
      </label>
      {#if !own}<div class="join" role="group" aria-label="Group by">
          {#each [{ value: "none", label: "All" }, { value: "person", label: "By person" }, { value: "app", label: "By app" }] as const as option (option.value)}
            <button
              type="button"
              class={[
                "btn join-item btn-sm",
                groupBy === option.value && "btn-active",
              ]}
              aria-pressed={groupBy === option.value}
              onclick={() => (groupBy = option.value)}>{option.label}</button
            >
          {/each}
        </div>{/if}
    </div>
    {#if loading}
      <LoadingState label="Loading connected apps" />
    {:else if !visible.length}
      <EmptyState
        class="m-4"
        title={delegations.length ? "No matches" : "No connected apps"}
        description={delegations.length
          ? "Try a different search."
          : "Apps show up here after someone allows them."}
      />
    {:else}
      <DataTable>
        <thead>
          <tr>
            <th class="trellis-primary">App</th>
            {#if !own}<th class="hidden sm:table-cell">Person</th>{/if}
            <th class="hidden sm:table-cell">Allowed</th>
            <th><span class="sr-only">Actions</span></th>
          </tr>
        </thead>
        <tbody>
          {#each sections as section (section.key)}
            {#if section.title}
              <tr class="bg-base-200/60">
                <th colspan={own ? 3 : 4} class="text-sm font-semibold">
                  {section.title}
                  <span class="font-normal text-base-content/55"
                    >· {section.entries.length}
                    {groupBy === "app"
                      ? section.entries.length === 1
                        ? "user"
                        : "users"
                      : section.entries.length === 1
                        ? "app"
                        : "apps"}</span
                  >
                </th>
              </tr>
            {/if}
            {#each section.entries as entry (entry.key)}
              {@const groups = groupedAccess(entry)}
              <tr>
                <td class="trellis-primary">
                  <div class="flex items-start gap-3 sm:items-center">
                    <span
                      class="grid h-9 w-9 shrink-0 max-sm:hidden place-items-center rounded-field bg-primary text-sm font-semibold text-primary-content"
                      aria-hidden="true">{appName(entry).charAt(0)}</span
                    >
                    <div class="min-w-0">
                      <span class="block font-medium">{appName(entry)}</span>
                      <span class="block text-xs text-base-content/60"
                        >{host(entry.origin)}{entry.delegations.length > 1
                          ? ` · ${entry.delegations.length} sign-ins`
                          : ""}</span
                      >
                      {#if !own}<span
                          class="block text-xs text-base-content/60 sm:hidden"
                          >{userNames.get(entry.principalId) ??
                            "Unknown user"}</span
                        >{/if}
                      <div class="mt-1 text-sm sm:hidden">
                        {@render allowedAccess(entry, groups)}
                      </div>
                    </div>
                  </div>
                </td>
                {#if !own}<td class="hidden sm:table-cell"
                    >{userNames.get(entry.principalId) ?? "Unknown user"}</td
                  >{/if}
                <td class="hidden max-w-md whitespace-normal sm:table-cell">
                  {@render allowedAccess(entry, groups)}
                </td>
                <td class="text-right">
                  {#if canPerform(authority.authority, "delegationsRevoke")}
                    <ActionMenu
                      widthClass="w-44"
                      ariaLabel={`Actions for ${appName(entry)}`}
                    >
                      <li>
                        <button
                          type="button"
                          class="text-error"
                          disabled={disconnecting !== null}
                          onclick={() => void disconnect(entry)}
                          >{disconnecting === entry.key
                            ? "Disconnecting..."
                            : "Disconnect"}</button
                        >
                      </li>
                    </ActionMenu>
                  {/if}
                </td>
              </tr>
            {/each}
          {/each}
        </tbody>
      </DataTable>
    {/if}
  </div>
</section>

<ConfirmationModal bind:this={confirmationModal} />
