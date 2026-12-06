<script lang="ts">
  import { page } from "$app/state";
  import type { Snippet } from "svelte";
  import { onDestroy } from "svelte";
  import {
    allowAutomaticSignIn,
    buildConsoleLoginUrl,
    resetAutomaticSignIn,
    SIGN_IN_STOPPED,
  } from "../auth";
  import {
    completeNavigation,
    currentNavigationToken,
  } from "../browser_telemetry";
  import { getVisibleNavSections, type NavSection } from "../control-panel.ts";
  import {
    ConsoleAuthority,
    provideConsoleAuthority,
  } from "../console/authority.svelte";
  import {
    TenantController,
    isSystemOnlyRoute,
    provideTenantController,
    routeUsesTenantScope,
  } from "../console/tenant.svelte";
  import {
    NotificationsController,
    setNotifications,
  } from "../notifications.svelte";
  import { getConnection, getTrellis, type ConnectionStatus } from "../trellis";
  import { setChangeAccess } from "../console/change_access.ts";
  import { canPerform } from "../console/operations.ts";
  import AppShell, { type RuntimeVersion } from "./AppShell.svelte";
  import LoadingScreen from "./LoadingScreen.svelte";
  import SignInFailed from "./SignInFailed.svelte";

  type Props = {
    children: Snippet;
  };

  let { children }: Props = $props();

  const connection = getConnection();
  const trellis = getTrellis();
  const notifications = setNotifications(new NotificationsController());

  // One authority object for the whole shell, published to context during
  // component initialization. It carries advisory identity/navigation metadata
  // and detects definitive session loss; it never decides whether a route
  // mounts or whether a request may be sent.
  const authority = new ConsoleAuthority(trellis);
  provideConsoleAuthority(authority);
  const tenantController = provideTenantController(new TenantController());

  const connectionStatus = $derived<ConnectionStatus["phase"]>(
    connection.status.phase,
  );
  const snapshot = $derived(authority.snapshot);
  const navSections = $derived<NavSection[]>(
    getVisibleNavSections(snapshot.authority)
      .map((section) => ({
        ...section,
        items: tenantController.isSystemAdmin
          ? section.items
          : section.items.filter((item) => !isSystemOnlyRoute(item.href)),
      }))
      .filter((section) => section.items.length > 0),
  );
  const contentScopeKey = $derived(
    routeUsesTenantScope(page.url.pathname)
      ? tenantController.activeTenantId
      : "global",
  );
  let signInStopped = $state(false);

  // A login redirect preserves the full current URL, including its query, so a
  // deep link such as a target action page survives sign-in.
  function redirectToLogin(automatic = false): void {
    if (automatic && !allowAutomaticSignIn()) {
      signInStopped = true;
      return;
    }
    window.location.href = buildConsoleLoginUrl({
      redirectTo: `${page.url.pathname}${page.url.search}`,
      location: window.location,
    });
  }

  // Ending this app session sends the user back through consent, where their
  // earlier choices are preselected and can be changed.
  setChangeAccess(async () => {
    try {
      await trellis.logout();
    } catch (error) {
      notifications.error(
        error instanceof Error ? error.message : "Could not end this session.",
        "Change access failed",
      );
      return;
    }
    authority.clear();
    // The person asked to sign in again, so earlier automatic sign-ins in
    // this tab don't count against it.
    resetAutomaticSignIn();
    redirectToLogin(false);
  });

  // Signing out ends the Portal login too, so the next sign-in asks who is
  // signing in: the Console is often used on shared computers.
  async function signOut(): Promise<void> {
    try {
      await trellis.logout({
        endPortalLogin: true,
        returnTo: new URL(
          buildConsoleLoginUrl({ redirectTo: "/console/profile" }),
          window.location.href,
        ).href,
      });
    } catch (error) {
      notifications.error(
        error instanceof Error
          ? error.message
          : "Could not revoke this app session.",
        "Sign out failed",
      );
      return;
    }
    authority.clear();
    resetAutomaticSignIn();
  }

  // The server's version, and a newer release when an administrator asks. A
  // failed read only leaves the header without it.
  let runtimeVersion = $state<RuntimeVersion | null>(null);
  // The shell stays behind the loading screen until its first account check
  // settles, so it appears whole instead of filling in piece by piece.
  let revealed = $state(false);

  // The account check alone decides when the shell shows. The version read
  // runs on its own, since an administrator's can wait on GitHub for an
  // hourly release check; the header shows the version whenever it arrives.
  function loadAuthority(): void {
    const token = currentNavigationToken();
    if (canPerform(trellis.ownAuthority.current ?? null, "runtimeVersion"))
      void trellis
        .runtimeVersion({})
        .orThrow()
        .then(
          (value) => {
            runtimeVersion = value;
          },
          () => undefined,
        );
    void authority.reload().then((result) => {
      tenantController.syncAuthority(result.authority);
      if (result.state === "ready") {
        void tenantController.refresh(trellis);
      }
      revealed = true;
      if (result.state === "auth-required") redirectToLogin(true);
      completeNavigation(token, result.state === "ready" ? "ok" : "error");
    });
  }

  // Exactly one initial Me request per usable connection, plus one after each
  // reconnection. Only a definitive expired/revoked/missing session redirects;
  // a recoverable failure stays a shell status with Retry.
  let wasConnected = false;

  $effect(() => {
    const connected = connectionStatus === "connected";
    if (!connected) {
      wasConnected = false;
      return;
    }
    if (wasConnected) return;
    wasConnected = true;
    loadAuthority();
  });

  onDestroy(() => {
    // Ends pending validations without dispatching more RPCs or redirects.
    authority.dispose();
    notifications.clear();
  });
</script>

{#if signInStopped}
  <SignInFailed problem={SIGN_IN_STOPPED} />
{:else}
  <AppShell
    profile={snapshot.profile}
    authority={snapshot.authority}
    {navSections}
    {connectionStatus}
    {runtimeVersion}
    authFailure={snapshot.state === "error" &&
    snapshot.failure?.code !== "not_allowed"
      ? (snapshot.failure?.message ?? "Could not verify your session.")
      : null}
    accountNotAllowed={snapshot.state === "forbidden" ||
      (snapshot.state === "error" && snapshot.failure?.code === "not_allowed")}
    onSignOut={signOut}
    onRetryAuthority={loadAuthority}
    activeTenant={tenantController.activeTenant}
    availableTenants={tenantController.availableTenants}
    isSystemAdmin={tenantController.isSystemAdmin}
    onSelectTenant={(tid) => tenantController.selectTenant(tid)}
  >
    {#key contentScopeKey}
      <div data-testid="console-ready" class="contents">
        {@render children()}
      </div>
    {/key}
  </AppShell>

  {#if !revealed && connectionStatus === "connected"}
    <LoadingScreen />
  {/if}
{/if}
