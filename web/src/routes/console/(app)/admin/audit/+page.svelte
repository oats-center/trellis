<script lang="ts">
  import { onDestroy, untrack } from "svelte";
  import { codecs } from "@oatscenter/trellis/generated";
  import { consoleUrl, resolve } from "$lib/console_paths";
  import { getTrellis } from "$lib/trellis";
  import type { apis } from "$lib/trellis-apis";
  import { getConsoleAuthority } from "$lib/console/authority.svelte.ts";
  import { canPerform } from "$lib/console/operations.ts";
  import { RequestScope } from "$lib/console/request_scope.ts";
  import { tablePage, traverseAll } from "$lib/console/paging.ts";
  import { sentenceName } from "$lib/console/plain_labels.ts";
  import { errorMessage } from "$lib/format";
  import CopyButton from "$lib/components/CopyButton.svelte";
  import DataPanel from "$lib/components/DataPanel.svelte";
  import EmptyState from "$lib/components/EmptyState.svelte";
  import Icon from "$lib/components/Icon.svelte";
  import LoadingState from "$lib/components/LoadingState.svelte";
  import NotAllowed from "$lib/components/NotAllowed.svelte";
  import PageToolbar from "$lib/components/PageToolbar.svelte";
  import Pager from "$lib/components/Pager.svelte";

  type Entry = apis.auth.AuditQueryOutput["items"][number];
  type Filters = apis.auth.AuditQueryInput;
  const trellis = getTrellis();
  const authority = getConsoleAuthority();
  const canRead = $derived(canPerform(authority.authority, "auditQuery"));
  const scope = new RequestScope("");
  onDestroy(() => scope.dispose());

  const events: Record<string, string> = {
    "login.failed": "Failed sign-in",
    "login.local": "Password sign-in",
    "login.oidc": "OIDC sign-in",
    "login.logout": "Signed out",
    "oauth.approve": "App access approved",
    "rpc.login.logout": "Signed out of a session",
    "rpc.login.revoke": "Sign-in revoked",
    "rpc.authorizationSession.revoke": "Session revoked",
    "rpc.connection.kick": "Connection closed",
    "rpc.roleAssignments.assign": "Role assigned",
    "rpc.roleAssignments.revoke": "Role removed",
    "rpc.capabilityGrants.grant": "Permission granted",
    "rpc.capabilityGrants.revoke": "Permission revoked",
    "rpc.users.identities.link": "Identity linked",
    "rpc.users.identities.unlink": "Identity unlinked",
    "rpc.users.password.change": "Password changed",
    "rpc.users.passwordReset.create": "Password reset requested",
    "rpc.signInSettings.update": "Sign-in settings changed",
    "rpc.oidcProviders.put": "OIDC provider saved",
    "rpc.users.create": "User created",
    "rpc.users.update": "User updated",
    "rpc.users.delete": "User deleted",
  };
  const reasons: Record<string, string> = {
    invalid_credentials: "Incorrect username or password",
    account_disabled: "Account disabled",
    password_disabled: "Password sign-in disabled",
    session_expired: "Browser session expired or invalid",
    sign_in_expired: "Sign-in expired or already used",
    sign_in_unavailable: "Trellis could not start a session",
    provider_refused: "Provider declined sign-in",
    no_linked_account: "No account linked to this provider",
    id_token_rejected: "ID token rejected",
    discovery_failed: "Could not load provider configuration",
    issuer_mismatch: "Unexpected provider issuer",
    invalid_client: "Provider rejected the client credentials",
    invalid_grant: "Provider rejected the authorization code",
    callback_expired:
      "Sign-in callback expired, already used or from a different session",
    callback_invalid: "Invalid callback",
    access_denied: "Provider denied access",
  };
  const clock = new Intl.DateTimeFormat(undefined, { timeStyle: "medium" });
  const date = new Intl.DateTimeFormat(undefined, { dateStyle: "medium" });
  const timezone = clock.resolvedOptions().timeZone;
  let search = $state("");
  let kind = $state("");
  let customKind = $state(false);
  let hours = $state(0);
  let actor = $state<Entry["actorPrincipalId"]>();
  let target = $state("");
  let following = $state<{ label: string; id: string }>();
  let entries = $state.raw<readonly Entry[]>([]);
  let providers = $state.raw(new Map<string, string>());
  let accounts = $state.raw(new Set<string>());
  let roles = $state.raw(new Map<string, string>());
  let apps = $state.raw(new Map<string, string>());
  let names = $state.raw(new Map<string, string>());
  let next = $state<string>();
  let history = $state.raw<(string | undefined)[]>([undefined]);
  let loading = $state(true);
  let error = $state("");
  let retryPath: (string | undefined)[] = [];
  let expanded = $state<string>();
  let filters: Filters = {};
  const short = (id: string) =>
    id.length > 20 ? id.slice(0, 5) + "…" + id.slice(-7) : id;
  const who = (id?: string) =>
    id ? (names.get(id) ?? "Name unavailable") : "System";
  const userUrl = (id: string) =>
    accounts.has(id) && canPerform(authority.authority, "usersGet")
      ? consoleUrl("/admin/users/edit", { query: { userId: id } })
      : undefined;
  const title = (key: string) =>
    Object.hasOwn(events, key)
      ? events[key]
      : sentenceName(key.replace(/^rpc\./, ""));
  const actors = $derived.by(() => {
    const choices = new Map(names);
    for (const entry of entries) {
      const id = entry.actorPrincipalId;
      if (id && !choices.has(id)) choices.set(id, short(id));
    }
    if (actor && !choices.has(actor)) choices.set(actor, short(actor));
    return [...choices].sort((a, b) => a[1].localeCompare(b[1]));
  });
  const filtered = $derived(
    !!(search || kind || hours || actor || target || following),
  );

  // Only use names the operator can read. IDs remain usable if the directory is unavailable.
  $effect(() => {
    if (!canRead || !canPerform(authority.authority, "usersList")) {
      names = new Map();
      accounts = new Set();
      return;
    }
    let cancelled = false;
    void traverseAll(async (page) => {
      if (cancelled) return { items: [] };
      const result = await trellis.usersList({ page }).orThrow();
      return { items: result.items, cursor: result.page.nextCursor };
    }).then(({ items }) => {
      if (cancelled) return;
      accounts = new Set(
        items.filter((user) => user.account).map((user) => user.principalId),
      );
      names = new Map(
        items.map((user) => [user.principalId, user.displayName]),
      );
    });
    return () => {
      cancelled = true;
    };
  });

  $effect(() => {
    if (!canRead || !canPerform(authority.authority, "oidcProvidersList")) {
      providers = new Map();
      return;
    }
    let cancelled = false;
    void traverseAll(async (page) => {
      if (cancelled) return { items: [] };
      const result = await trellis.oidcProvidersList({ page }).orThrow();
      return { items: result.items, cursor: result.page.nextCursor };
    }).then(({ items }) => {
      if (!cancelled)
        providers = new Map(
          items.map((provider) => [provider.providerId, provider.title]),
        );
    });
    return () => {
      cancelled = true;
    };
  });

  // Only load the optional directories that this page of results uses.
  const hasRoles = $derived(
    entries.some(
      ({ data }) => data && typeof data === "object" && "roleId" in data,
    ),
  );
  const hasApps = $derived(
    entries.some(
      ({ data }) =>
        data &&
        typeof data === "object" &&
        ("clientId" in data || "client_id" in data),
    ),
  );
  $effect(() => {
    if (!canRead || !canPerform(authority.authority, "rolesList")) {
      roles = new Map();
      return;
    }
    if (!hasRoles) return;
    let cancelled = false;
    void traverseAll(async (page) => {
      if (cancelled) return { items: [] };
      const result = await trellis.rolesList({ page }).orThrow();
      return { items: result.items, cursor: result.page.nextCursor };
    }).then(({ items }) => {
      if (!cancelled)
        roles = new Map(items.map((role) => [role.roleId, role.title]));
    });
    return () => {
      cancelled = true;
    };
  });
  $effect(() => {
    if (!canRead || !canPerform(authority.authority, "oAuthClientsList")) {
      apps = new Map();
      return;
    }
    if (!hasApps) return;
    let cancelled = false;
    void traverseAll(async (page) => {
      if (cancelled) return { items: [] };
      const result = await trellis.oAuthClientsList({ page }).orThrow();
      return { items: result.items, cursor: result.page.nextCursor };
    }).then(({ items }) => {
      if (!cancelled)
        apps = new Map(items.map((app) => [app.clientId, app.title]));
    });
    return () => {
      cancelled = true;
    };
  });

  async function load(path: (string | undefined)[] = [undefined]) {
    if (!canRead) return;
    const query = filters;
    const page = tablePage(path.at(-1));
    const token = scope.begin();
    loading = true;
    error = "";
    try {
      const result = await trellis.auditQuery({ ...query, page }).orThrow();
      if (!scope.isCurrent(token)) return;
      entries = result.items;
      next = result.page.nextCursor;
      history = path;
      expanded = undefined;
    } catch (cause) {
      if (scope.isCurrent(token)) {
        error = errorMessage(cause);
        retryPath = path;
      }
    } finally {
      if (scope.settle(token)) loading = false;
    }
  }

  function apply() {
    const eventKind = kind.trim();
    const text = following?.id ?? search.trim();
    filters = {
      ...(eventKind ? { kind: eventKind } : {}),
      ...(text ? { search: text } : {}),
      ...(actor ? { actorPrincipalId: actor } : {}),
      ...(target ? { targetId: target } : {}),
      ...(hours
        ? {
            since: codecs.timestamp.decode(
              new Date(Date.now() - hours * 3600000).toISOString(),
            ),
          }
        : {}),
    };
    if (scope.setKey(JSON.stringify(filters))) {
      entries = [];
      history = [undefined];
      next = undefined;
      expanded = undefined;
    }
    void load();
  }

  function focusOn(field: "actor" | "target" | "kind" | "all", entry?: Entry) {
    search = "";
    following = undefined;
    kind = field === "kind" ? (entry?.kind ?? "") : "";
    customKind = !!kind && !Object.hasOwn(events, kind);
    actor = field === "actor" ? entry?.actorPrincipalId : undefined;
    target = field === "target" ? (entry?.targetId ?? "") : "";
    if (field === "all") hours = 0;
    apply();
  }

  $effect(() => {
    if (!canRead) {
      scope.invalidate();
      entries = [];
      next = undefined;
      return;
    }
    untrack(apply);
    return () => scope.invalidate();
  });

  const rows = $derived(
    entries.map((entry) => {
      const data = entry.data;
      const info =
        data && typeof data === "object" && !Array.isArray(data) ? data : {};
      const failed = entry.kind === "login.failed";
      const signIn =
        entry.kind === "login.local" || entry.kind === "login.oidc";
      const session =
        signIn && Array.isArray(data) && typeof data[0] === "string"
          ? data[0]
          : failed && typeof info.sessionId === "string"
            ? info.sessionId
            : "";
      const attempted =
        failed && typeof info.attemptedPrincipalId === "string"
          ? info.attemptedPrincipalId
          : "";
      const account =
        attempted ||
        (typeof info.userId === "string"
          ? info.userId
          : typeof info.principalId === "string"
            ? info.principalId
            : "");
      const provider =
        entry.kind === "login.oidc" &&
        Array.isArray(data) &&
        typeof data[1] === "string"
          ? data[1]
          : typeof info.providerId === "string"
            ? info.providerId
            : "";
      const method = failed
        ? info.method === "oidc"
          ? "OIDC"
          : "Password"
        : "";
      const role = typeof info.roleId === "string" ? info.roleId : "";
      const client = info.clientId ?? info.client_id;
      const app =
        typeof client === "string"
          ? (apps.get(client) ??
            (client === "trellis.console" ? "Trellis Console" : "App"))
          : "";
      const subject = account
        ? who(account)
        : provider
          ? (providers.get(provider) ?? "Sign-in provider")
          : role
            ? (roles.get(role) ?? "Role")
            : app ||
              (failed
                ? "Unknown account"
                : session
                  ? "Browser session"
                  : (names.get(entry.targetId) ?? ""));
      const rawReason = [info.reason, info.error, info.code].find(
        (value) => typeof value === "string" && value,
      );
      const reason =
        typeof rawReason === "string"
          ? failed
            ? Object.hasOwn(reasons, rawReason)
              ? reasons[rawReason]
              : sentenceName(rawReason)
            : rawReason
          : "";
      const people = [
        { label: "Actor", id: entry.actorPrincipalId },
        { label: failed ? "Attempted account" : "Account", id: account },
      ];
      const instant = new Date(entry.createdAt);
      return {
        entry,
        subject,
        attempted,
        people,
        provider,
        role,
        app,
        account,
        method,
        session,
        reason,
        day: date.format(instant),
        time: clock.format(instant),
      };
    }),
  );
</script>

<PageToolbar
  title="Security audit"
  description="Investigate failed sign-ins, follow a session or review changes to access."
>
  {#snippet actions()}
    <button
      type="button"
      class="btn btn-outline btn-sm"
      disabled={!canRead || loading}
      onclick={apply}><Icon name="refresh" size={15} />Refresh</button
    >
  {/snippet}
</PageToolbar>

{#if authority.state === "ready" && !canRead}
  <NotAllowed what="see the security audit log" />
{:else}
  <form
    class="filters"
    onsubmit={(event) => {
      event.preventDefault();
      apply();
    }}
  >
    <label class="input input-sm w-full min-w-0">
      <Icon name="search" size={16} />
      <input
        type="search"
        placeholder="Search IDs, event or details"
        aria-label="Search audit log"
        maxlength="256"
        oninput={() => (following = undefined)}
        bind:value={search}
      />
    </label>
    <select
      class="select select-sm w-full"
      aria-label="Event type"
      value={customKind ? "*" : kind}
      onchange={(event) => {
        const value = event.currentTarget.value;
        customKind = value === "*";
        kind = customKind ? "" : value;
        if (kind === "login.failed") actor = undefined;
        apply();
      }}
    >
      <option value="">All events</option>
      {#each Object.entries(events) as [key, label]}<option value={key}
          >{label}</option
        >{/each}
      <option value="*">Exact event kind…</option>
    </select>
    <select
      class="select select-sm w-full"
      disabled={kind === "login.failed"}
      aria-label="Filter by actor"
      value={actor ?? ""}
      onchange={(event) => {
        actor = event.currentTarget.value
          ? codecs.ulid.decode(event.currentTarget.value)
          : undefined;
        apply();
      }}
    >
      <option value=""
        >{kind === "login.failed" ? "Unverified" : "All actors"}</option
      >
      {#each actors as [id, name], index (id)}
        <option value={id}
          >{name}{actors[index - 1]?.[1] === name ||
          actors[index + 1]?.[1] === name
            ? " · " + short(id)
            : ""}</option
        >
      {/each}
    </select>
    <select
      class="select select-sm w-full"
      aria-label="Time period"
      value={hours}
      onchange={(event) => {
        hours = Number(event.currentTarget.value);
        apply();
      }}
    >
      <option value={0}>All time</option>
      <option value={1}>Past hour</option>
      <option value={24}>Past 24 hours</option>
      <option value={168}>Past 7 days</option>
      <option value={720}>Past 30 days</option>
    </select>
    <button class="btn btn-sm btn-primary" type="submit">Search</button>
    {#if customKind}
      <input
        type="text"
        aria-label="Exact event kind"
        placeholder="Exact event kind"
        class="input input-sm w-full"
        maxlength="256"
        bind:value={kind}
      />
    {/if}
  </form>
  <div
    class="my-3 flex items-center flex-wrap gap-2 text-xs text-base-content/75"
  >
    <button
      class="btn btn-xs"
      class:btn-soft={kind === "login.failed"}
      class:btn-ghost={kind !== "login.failed"}
      aria-pressed={kind === "login.failed"}
      onclick={() => {
        kind = kind === "login.failed" ? "" : "login.failed";
        customKind = false;
        actor = undefined;
        apply();
      }}><Icon name="shield" size={14} />Failed sign-ins</button
    >
    {#if following}
      <button
        class="btn btn-sm btn-soft"
        onclick={() => {
          following = undefined;
          apply();
        }}>{following.label} <Icon name="close" size={14} /></button
      >
    {/if}
    {#if target}<button
        class="btn btn-sm btn-soft"
        onclick={() => {
          target = "";
          apply();
        }}>Same target <Icon name="close" size={14} /></button
      >{/if}
    {#if filtered}<button
        class="btn btn-ghost btn-xs"
        onclick={() => focusOn("all")}>Clear filters</button
      >{/if}
    <span class="ml-auto">Newest first · {timezone}</span>
  </div>
  {#if error}
    <div class="alert alert-error mb-3 text-sm" role="alert">
      <div>
        Couldn’t load audit events. <button
          class="link"
          onclick={() => void load(retryPath)}>Try again</button
        >
        <details><summary>Details</summary>{error}</details>
      </div>
    </div>
  {/if}
  {#if loading && !entries.length}<LoadingState label="Loading audit events" />
  {:else if entries.length}
    <section
      aria-label="Audit events"
      class="trellis-section audit"
      aria-busy={loading}
    >
      <div class="line labels" aria-hidden="true">
        <span>Time</span><span>Event</span><span>Actor</span><span>Target</span>
      </div>
      {#each rows as row, i (row.entry.auditId)}
        {@const item = row.entry}
        {@const open = expanded === item.auditId}
        {@const warning = /revoke|kick|unlink|delete|denied|failed/i.test(
          item.kind,
        )}
        {#if row.day !== rows[i - 1]?.day}<h2>{row.day}</h2>{/if}
        <article class:open>
          <button
            class="line record"
            type="button"
            aria-expanded={open}
            onclick={() => (expanded = open ? undefined : item.auditId)}
          >
            <time datetime={item.createdAt}>{row.time}</time>
            <span class="event">
              <span class:warning class="event-icon"
                ><Icon
                  name={warning
                    ? "shield"
                    : item.kind.startsWith("login.")
                      ? "key"
                      : "activity"}
                  size={16}
                /></span
              >
              <span
                ><strong
                  >{title(item.kind)}{row.method
                    ? " · " + row.method
                    : ""}</strong
                >{#if row.reason}<small>{row.reason}</small>{/if}</span
              >
            </span>
            <span class="actor"
              ><span class="sr-only">Actor </span>{row.method
                ? "Unverified"
                : who(item.actorPrincipalId)}</span
            >
            <span class="target"
              ><span class="sr-only">Target </span>{row.subject || "—"}</span
            >
            <span class="chevron"
              ><Icon
                name={open ? "chevronUp" : "chevronDown"}
                size={16}
              /></span
            >
          </button>
          {#if open}
            <div class="detail">
              <div>
                <dl>
                  {#each row.people as person}
                    {#if person.id}
                      {@const href = userUrl(person.id)}
                      <div>
                        <dt>{person.label}</dt>
                        <dd>
                          {#if href}<a class="link" {href}>{who(person.id)}</a
                            >{:else}{who(person.id)}{/if}
                        </dd>
                      </div>
                    {/if}
                  {/each}
                  {#if row.app}<div>
                      <dt>App</dt>
                      <dd>{row.app}</dd>
                    </div>{/if}
                  {#if row.role}
                    <div>
                      <dt>Role</dt>
                      <dd>
                        {#if roles.has(row.role) && canPerform(authority.authority, "rolesGet")}
                          <a
                            class="link"
                            href={consoleUrl("/admin/roles/edit", {
                              query: { roleId: row.role },
                            })}>{roles.get(row.role)}</a
                          >
                        {:else}{roles.get(row.role) ?? "Name unavailable"}{/if}
                      </dd>
                    </div>
                  {/if}
                  {#if row.provider}
                    <div>
                      <dt>Provider</dt>
                      <dd>
                        {#if providers.has(row.provider)}
                          <a class="link" href={resolve("/admin/sign-in")}
                            >{providers.get(row.provider)} · Sign-in settings</a
                          >
                        {:else}Name unavailable{/if}
                      </dd>
                    </div>
                  {/if}
                  <div>
                    <dt>Recorded</dt>
                    <dd>{row.day} · {row.time} {timezone}</dd>
                  </div>
                </dl>
                <div class="flex flex-wrap gap-2 mt-4">
                  {#each [["Follow session", row.session], ["Find account activity", row.attempted]] as [action, id]}
                    {#if id && id !== following?.id}<button
                        class="btn btn-sm btn-outline"
                        onclick={() => {
                          actor = undefined;
                          kind = "";
                          customKind = false;
                          target = "";
                          search = "";
                          following = {
                            id,
                            label:
                              action === "Follow session"
                                ? "Session · " + row.time
                                : "Account · " + who(id),
                          };
                          apply();
                        }}>{action}</button
                      >{/if}{/each}
                  {#if item.actorPrincipalId && item.actorPrincipalId !== actor}<button
                      class="btn btn-sm btn-outline"
                      onclick={() => focusOn("actor", item)}
                      >Show actor activity</button
                    >{/if}
                  {#if !row.session && !target}<button
                      class="btn btn-sm btn-outline"
                      onclick={() => focusOn("target", item)}
                      >Same target</button
                    >{/if}
                  {#if kind !== item.kind}<button
                      class="btn btn-sm btn-ghost"
                      onclick={() => focusOn("kind", item)}
                      >Same event type</button
                    >{/if}
                </div>
              </div>
              <details class="references">
                <summary class="cursor-pointer font-medium"
                  >IDs and event data</summary
                >
                <dl class="mt-3">
                  {#each [["Actor", item.actorPrincipalId], ["Account", row.account], ["Session", row.session], ["Target", item.targetId], ["Event kind", item.kind], ["Audit ID", item.auditId], ["Tenant", item.tenantId]] as [label, value]}
                    {#if value}<div>
                        <dt>{label}</dt>
                        <dd>
                          {value}<CopyButton
                            {value}
                            label={`Copy ${label?.toLowerCase()}`}
                          />
                        </dd>
                      </div>{/if}
                  {/each}
                </dl>
                <DataPanel value={item.data} label="Event data" />
              </details>
            </div>
          {/if}
        </article>
      {/each}
      <Pager
        summary={loading
          ? "Updating…"
          : `Page ${history.length} · ${entries.length} event${entries.length === 1 ? "" : "s"} shown`}
        canPrevious={history.length > 1}
        canNext={!!next}
        busy={loading}
        onPrevious={() => void load(history.slice(0, -1))}
        onNext={() => void load([...history, next])}
      />
    </section>
  {:else if !error}
    <EmptyState
      title={filtered ? "No matching events" : "No audit events yet"}
      description={filtered
        ? "Try a wider time range or clear the filters."
        : "Recorded sign-ins and access changes will appear here."}
    />
    {#if history.length > 1}<button
        class="btn btn-sm"
        onclick={() => void load(history.slice(0, -1))}>Previous page</button
      >{/if}
  {/if}
{/if}

<style>
  .filters {
    display: grid;
    grid-template-columns:
      minmax(13rem, 1.3fr) minmax(10rem, 1fr) minmax(9rem, 1fr)
      9rem auto;
    gap: 0.6rem;
  }
  .audit {
    overflow: hidden;
    container-type: inline-size;
    font-size: 0.875rem;
  }
  .line {
    display: grid;
    align-items: center;
    grid-template-columns:
      7rem minmax(0, 1.5fr) minmax(0, 1fr) minmax(0, 1fr)
      1rem;
    gap: 1rem;
    padding: 0.8rem 1.15rem;
    width: 100%;
    text-align: left;
    overflow-wrap: anywhere;
  }
  .labels,
  dt,
  h2 {
    font-size: 0.75rem;
    font-weight: 600;
    color: color-mix(
      in oklab,
      var(--color-base-content) 76%,
      var(--color-base-100)
    );
  }
  h2 {
    padding: 0.45rem 1.15rem;
    background: var(--color-base-200);
  }
  article + article {
    border-top: 1px solid var(--color-base-300);
  }
  .record {
    cursor: pointer;
  }
  .record:focus-visible {
    outline: 2px solid var(--color-primary);
    outline-offset: -2px;
  }
  .record:hover,
  .open .record {
    background: color-mix(
      in oklab,
      var(--color-primary) 8%,
      var(--color-base-100)
    );
  }
  time,
  .target,
  small {
    font-size: 0.8125rem;
    font-variant-numeric: tabular-nums;
    color: color-mix(
      in oklab,
      var(--color-base-content) 76%,
      var(--color-base-100)
    );
  }
  .event {
    display: flex;
    align-items: center;
    gap: 0.65rem;
  }
  .event-icon {
    color: var(--color-base-content);
    opacity: 0.72;
  }
  .warning {
    color: var(--color-error);
    opacity: 1;
  }
  strong {
    font-weight: 600;
  }
  small {
    display: block;
  }
  .detail {
    align-items: start;
    display: grid;
    grid-template-columns: minmax(0, 1fr) minmax(0, 1.3fr);
    gap: 1.5rem;
    padding: 1.15rem;
    border-top: 1px solid var(--color-base-300);
  }
  dl > div {
    display: grid;
    grid-template-columns: 8rem minmax(0, 1fr);
    align-items: baseline;
    gap: 0.5rem;
    margin-bottom: 0.4rem;
  }
  dd {
    display: flex;
    align-items: baseline;
    justify-content: space-between;
    gap: 0.25rem;
    font-size: 0.8rem;
    overflow-wrap: anywhere;
  }
  dd a {
    text-decoration: underline;
    text-underline-offset: 0.2em;
    font-weight: 600;
  }
  .references dd {
    font-family: ui-monospace, monospace;
  }
  .references dl > div {
    grid-template-columns: 5.5rem minmax(0, 1fr);
  }
  @container (max-width:46rem) {
    .labels,
    .target {
      display: none;
    }
    .record {
      grid-template-columns: minmax(0, 1fr) auto 1rem;
      gap: 0.2rem 0.55rem;
      padding: 0.8rem;
    }
    .event {
      grid-column: 1;
      grid-row: 1;
    }
    .event-icon {
      display: none;
    }
    .actor {
      grid-column: 1;
      grid-row: 2;
      font-size: 0.8125rem;
    }
    time {
      grid-column: 2;
      grid-row: 1/3;
      font-size: 0.75rem;
    }
    .chevron {
      grid-column: 3;
      grid-row: 1/3;
    }
    dl > div {
      grid-template-columns: 4.5rem minmax(0, 1fr);
    }
    .detail {
      grid-template-columns: minmax(0, 1fr);
      padding: 0.8rem;
    }
  }
  @media (max-width: 74rem) {
    .filters {
      grid-template-columns: minmax(0, 1fr) minmax(0, 1fr);
    }
    .filters label {
      grid-column: 1/-1;
    }
  }
</style>
