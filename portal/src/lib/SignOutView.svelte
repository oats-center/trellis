<script lang="ts">
  import { onMount } from "svelte";
  import { ulid } from "ulid";
  import { errorReference } from "../portal_types";
  import { readCsrf } from "./portal_helpers";

  interface Props {
    csrf: string;
    returnTo: string;
    onCsrfRenewed: (token: string) => void;
  }

  let { csrf, returnTo, onCsrfRenewed }: Props = $props();

  let signedOut = $state(false);
  let signOutFailed = $state(false);
  /** When Trellis failed to end the login: the reference its log line has. */
  let signOutReference = $state<string | null>(null);
  // IDs carry their kind's prefix: `RQ` a request.
  const logoutRequest = `RQ${ulid()}`;

  /**
   * Ends the Portal login on this browser, then returns to the app. Only the
   * server says the login is gone, so the page asks it even without a CSRF
   * cookie, and an answer that fails or never comes keeps the retry screen.
   * A login refused for its CSRF token (`invalid_request`), as when the
   * browser lost only its CSRF cookie, gets a new token from Trellis and is
   * signed out with that once.
   */
  async function endPortalLogin(): Promise<void> {
    signOutFailed = false;
    signOutReference = null;
    const deadline = AbortSignal.timeout(30_000);
    const logout = (token: string) =>
      fetch(`/portal/logout`, {
        method: "POST",
        credentials: "same-origin",
        body: new URLSearchParams({ csrf: token, request_id: logoutRequest }),
        signal: deadline,
      });
    try {
      let currentCsrf = csrf;
      let response = await logout(currentCsrf);
      let refusal = response.ok
        ? null
        : (await response.json().catch(() => null))?.error;
      if (refusal === "invalid_request") {
        const renewed = await fetch(`/portal/csrf`, {
          method: "POST",
          credentials: "same-origin",
          signal: deadline,
        });
        if (renewed.ok) {
          currentCsrf = readCsrf();
          onCsrfRenewed(currentCsrf);
          response = await logout(currentCsrf);
          refusal = response.ok
            ? null
            : (await response.json().catch(() => null))?.error;
        } else {
          response = renewed;
          refusal = (await renewed.json().catch(() => null))?.error;
        }
      }
      // access_denied: no Portal login is left to end.
      if (!response.ok && refusal !== "access_denied") {
        signOutReference = errorReference(
          response.headers.get("Trellis-Reference"),
        );
        throw new Error("logout_failed");
      }
      if (returnTo) window.location.replace(returnTo);
      else signedOut = true;
    } catch {
      signOutFailed = true;
    }
  }

  onMount(() => {
    void endPortalLogin();
  });
</script>

<main class="card narrow center">
  {#if signOutFailed}
    <h1>We couldn't sign you out</h1>
    {#if signOutReference}
      <p class="muted" role="alert">
        Something went wrong on the server. You're still signed in. Try again.
        <span class="refusal-code">Reference: {signOutReference}</span>
      </p>
    {:else}
      <p class="muted" role="alert">Check your connection and try again.</p>
    {/if}
    <button class="button block" type="button" onclick={endPortalLogin}
      >Try again</button
    >
  {:else if signedOut}
    <h1>You're signed out</h1>
    <p class="muted">You can close this window.</p>
  {:else}
    <h1>Signing you out…</h1>
  {/if}
</main>
