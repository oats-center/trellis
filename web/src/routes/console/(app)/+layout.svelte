<script lang="ts">
  import { TrellisProvider } from "@oatscenter/trellis-svelte";
  import type { Snippet } from "svelte";
  import { onMount } from "svelte";
  import {
    setSelectedTrellisUrl,
    signInHandoff,
    trellisApp,
  } from "$lib/trellis-context.svelte";
  import AuthenticatedApp from "$lib/components/AuthenticatedApp.svelte";
  import LoadingScreen from "$lib/components/LoadingScreen.svelte";
  import AdminAccountRedirect from "$lib/components/AdminAccountRedirect.svelte";
  import SignInFailed from "$lib/components/SignInFailed.svelte";
  import {
    allowAutomaticSignIn,
    buildConsoleLoginUrl,
    consoleReturnKey,
    resolveConsolePath,
    SIGN_IN_STOPPED,
  } from "$lib/auth";
  import {
    buildAdminAccountLoginUrl,
    consumeAdminAccountToken,
  } from "$lib/admin_account";
  import { APP_CONFIG, consoleAuthOptions } from "$lib/config";
  import { connectionProblem } from "$lib/connection_problem";

  type Props = {
    children: Snippet;
  };
  let { children }: Props = $props();
  // Arriving from sign-in, the shell uses the session it just connected.
  const connected = signInHandoff.client;
  signInHandoff.client = undefined;
  let initialized = $state(false);
  let adminAccountToken = $state<string | null>(null);
  let signInStopped = $state(false);

  function currentPath(): string {
    return window.location.pathname + window.location.search;
  }

  onMount(() => {
    const currentUrl = new URL(window.location.href);
    adminAccountToken = consumeAdminAccountToken(currentUrl);
    if (adminAccountToken) {
      window.history.replaceState(window.history.state, "", currentUrl);
    }
    if (!APP_CONFIG.authUrl) {
      window.location.href = buildConsoleLoginUrl({
        redirectTo: currentPath(),
        location: window.location,
      });
      return;
    }

    setSelectedTrellisUrl(APP_CONFIG.authUrl);
    initialized = true;
  });

  function redirectToLogin(loginUrl: string): void {
    // Asking to approve something the person just used is their own action;
    // anything else leaves on its own and could repeat forever.
    if (!navigator.userActivation?.isActive && !allowAutomaticSignIn()) {
      signInStopped = true;
      return;
    }
    sessionStorage.setItem(consoleReturnKey(), currentPath());
    if (loginUrl) {
      if (adminAccountToken) {
        const setupUrl = buildAdminAccountLoginUrl(loginUrl, adminAccountToken);
        if (setupUrl) {
          adminAccountToken = null;
          window.location.href = setupUrl;
          return;
        }
      }
      window.location.href = loginUrl;
      return;
    }

    window.location.href = buildConsoleLoginUrl({
      redirectTo: currentPath(),
      location: window.location,
      authError: "Your session ended. Sign in again.",
    });
  }

  let recovering = $state(false);

  function recoverAuth(): void {
    if (recovering) return;
    if (!allowAutomaticSignIn()) {
      signInStopped = true;
      return;
    }
    recovering = true;
    window.location.href = buildConsoleLoginUrl({
      redirectTo: currentPath(),
      location: window.location,
    });
  }

  function goToConsole(): void {
    window.location.href = resolveConsolePath("/console", window.location);
  }
</script>

{#if signInStopped}
  <SignInFailed problem={SIGN_IN_STOPPED} />
{:else if initialized}
  <TrellisProvider
    {trellisApp}
    auth={consoleAuthOptions()}
    {connected}
    onAuthRequired={redirectToLogin}
    onRecoverableAuthError={recoverAuth}
  >
    {#snippet loading()}<LoadingScreen />{/snippet}
    {#snippet recoveringAuth()}<LoadingScreen />{/snippet}

    {#snippet error(connectError)}
      <div
        class="flex min-h-screen items-center justify-center bg-base-200 px-4 py-10"
      >
        <div class="flex flex-col items-center text-center">
          <svg
            class="mb-6 h-16 w-16 text-base-content/30"
            viewBox="0 0 24 24"
            fill="none"
            stroke="currentColor"
            stroke-width="1.5"
            stroke-linecap="round"
            stroke-linejoin="round"
          >
            <path d="M18 10h-4V6" />
            <path d="M14 10l7.03-7.03a2.12 2.12 0 0 1 3 3L17 13" />
            <path d="M6 14h4v4" />
            <path d="M10 14l-7.03 7.03a2.12 2.12 0 0 1-3-3L7 11" />
          </svg>
          <h1 class="text-xl font-semibold">Something went wrong</h1>
          <p class="mt-2 max-w-sm text-sm text-base-content/60">
            We couldn't load the console. This might be a temporary issue.
          </p>
          <p class="mt-1 max-w-sm text-sm text-base-content/60">
            {connectionProblem(connectError)}
          </p>
          <div class="mt-6 flex flex-col gap-3">
            <button class="btn btn-primary btn-sm" onclick={goToConsole}
              >Go to console</button
            >
          </div>
        </div>
      </div>
    {/snippet}

    {#if adminAccountToken}
      <AdminAccountRedirect token={adminAccountToken} />
    {:else}
      <AuthenticatedApp>
        {@render children()}
      </AuthenticatedApp>
    {/if}
  </TrellisProvider>
{:else}
  <LoadingScreen />
{/if}
