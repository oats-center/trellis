<script lang="ts">
  import { onMount } from "svelte";
  import Mark from "./Mark.svelte";
  import {
    errorReference,
    type Consent,
    type DeviceStep,
    type Provider,
    type Refusal,
    type SignIn,
    type Theme,
    type WorkspaceSelection,
  } from "./portal_types";
  import ConsentView from "./lib/ConsentView.svelte";
  import DeviceActivationView from "./lib/DeviceActivationView.svelte";
  import EnrollmentView from "./lib/EnrollmentView.svelte";
  import SignInView from "./lib/SignInView.svelte";
  import SignOutView from "./lib/SignOutView.svelte";
  import WorkspaceSelectView from "./lib/WorkspaceSelectView.svelte";
  import { readCsrf } from "./lib/portal_helpers";

  const query = new URL(window.location.href).searchParams;
  const path = window.location.pathname;
  // A server failure's reference finds its line in the Trellis log.
  const failureReference = errorReference(query.get("reference"));

  // What the server rendered into the page, so the sign-in and consent pages
  // show whole from their first paint instead of shifting as requests answer.
  const served = ((): {
    signIn?: SignIn | null;
    consent?: Consent;
    device?: DeviceStep;
    workspaceSelection?: WorkspaceSelection;
    theme?: Theme | null;
    /** Someone was already signed in: ask before continuing as them. */
    confirmAccount?: boolean;
  } => {
    try {
      return JSON.parse(
        document.getElementById("portal-data")?.textContent ?? "{}",
      );
    } catch {
      return {};
    }
  })();

  const transaction = query.get("transaction") ?? "";
  const login = path === "/login";
  const workspaceSelection = served.workspaceSelection ?? null;
  const selectingWorkspace =
    path === "/select-workspace" || workspaceSelection !== null;
  const device = path === "/device";
  const deviceStep = served.device ?? null;
  const deviceComplete = path === "/device/complete";
  const enrollment = path === "/device-enrollment";
  const enrollmentComplete = path === "/device-enrollment/complete";
  const reviewId = query.get("reviewId") ?? "";
  // The server validated this return address before serving the page.
  const signingOut = path === "/logout";
  const returnTo = query.get("post_logout_redirect_uri") ?? "";

  let csrf = $state(readCsrf());
  const view = served.consent ?? null;
  const confirmAccount = served.confirmAccount === true;
  let error = $state(false);
  const providers: Provider[] = served.signIn?.providers ?? [];
  const localIdentity = served.signIn?.localIdentity ?? true;
  const refusal: Refusal | undefined = served.signIn?.refusal;
  const signUp: SignIn["signUp"] = served.signIn?.signUp ?? {
    password: false,
    providers: false,
  };
  const passwordMinLength = served.signIn?.passwordMinLength ?? null;
  let providerError = $state(false);
  // The server marks pages it serves with Trellis-generated certificates.
  const generatedTls =
    document.documentElement.hasAttribute("data-generated-tls");
  let theme = $state.raw<Theme>(
    served.theme ?? {
      name: null,
      logo: null,
      colors: {},
      darkColors: {},
      copy: {},
    },
  );
  const brand = $derived(theme.name ?? "Trellis");

  // The server picks the theme from its own record of this transaction.
  onMount(() => {
    const controller = new AbortController();
    const dark = window.matchMedia("(prefers-color-scheme: dark)");
    const paint = () => {
      const root = document.documentElement.style;
      // theme-mode.js sets data-theme only for a saved light or dark choice.
      const saved = document.documentElement.getAttribute("data-theme");
      const palette = (saved ? saved === "dark" : dark.matches)
        ? theme.darkColors
        : theme.colors;
      for (const name of new Set([
        ...Object.keys(theme.colors),
        ...Object.keys(theme.darkColors),
      ])) {
        const value = palette[name];
        if (value) root.setProperty(`--${name}`, value);
        else root.removeProperty(`--${name}`);
      }
    };
    dark.addEventListener("change", paint);
    if ("theme" in served) {
      paint();
      return () => dark.removeEventListener("change", paint);
    }
    void fetch(
      `/portal/theme${transaction ? `?transaction=${encodeURIComponent(transaction)}` : ""}`,
      { credentials: "same-origin", signal: controller.signal },
    )
      .then((response) => (response.ok ? response.json() : null))
      .then((loaded: Theme | null) => {
        if (!loaded) return;
        theme = loaded;
        paint();
      })
      .catch(() => {});
    return () => {
      controller.abort();
      dark.removeEventListener("change", paint);
    };
  });

  onMount(() => {
    if (signingOut) return;
    if (enrollmentComplete) {
      sessionStorage.removeItem(`trellis.device-review.${reviewId}`);
      return;
    }
    if (enrollment) {
      if (!reviewId || !csrf) error = true;
      return;
    }
    if (deviceComplete) return;
    if (device) {
      if (!deviceStep || !csrf) error = true;
      return;
    }
    if (selectingWorkspace) {
      if (
        !workspaceSelection ||
        !csrf ||
        (!transaction && !workspaceSelection.transaction)
      )
        error = true;
      return;
    }
    if (!transaction || !csrf) {
      error = true;
      return;
    }
    // The sign-in and consent pages arrive with their data.
    if (login) {
      if (!served.signIn) providerError = true;
      return;
    }
    if (!view) error = true;
  });
</script>

<svelte:head
  ><title
    >{device || deviceComplete || enrollment || enrollmentComplete
      ? "Connect a device"
      : signingOut
        ? "Sign out"
        : login
          ? "Sign in"
          : selectingWorkspace
            ? "Choose a workspace"
            : confirmAccount
              ? "Continue"
              : "Allow access"} · {brand}</title
  ></svelte:head
>

{#if generatedTls}
  <p class="tls-notice" role="status">
    This Trellis is using self-generated certificates and may not be suitable
    for production.
  </p>
{/if}

<header class="brand">
  {#if theme.logo}<img class="brand-logo" src={theme.logo} alt="" />{:else}<Mark
      size={22}
    />{/if}<span>{brand}</span>
</header>

{#if signingOut}
  <SignOutView {csrf} {returnTo} onCsrfRenewed={(token) => (csrf = token)} />
{:else if error}
  <main class="card narrow center">
    <h1>This sign-in link has expired</h1>
    <p class="muted" role="alert">Go back to the app and sign in again.</p>
  </main>
{:else if enrollmentComplete}
  {@const approved = query.get("decision") === "approved"}
  <main class="card narrow center">
    <span class={["status-icon", approved ? "ok" : "denied"]} aria-hidden="true"
    ></span>
    <h1>{approved ? "Device approved" : "Request rejected"}</h1>
    <p class="muted">
      {approved
        ? "The device can connect now. You can close this window."
        : "The device won't be able to connect. You can close this window."}
    </p>
  </main>
{:else if enrollment}
  <EnrollmentView
    {csrf}
    {reviewId}
    {query}
    {failureReference}
    initialProviders={providers}
    initialLocalIdentity={localIdentity}
    initialRefusal={refusal}
    onCsrfRenewed={(token) => (csrf = token)}
  />
{:else if deviceComplete}
  {@const approved = query.get("decision") === "approved"}
  <main class="card narrow center">
    <span class={["status-icon", approved ? "ok" : "denied"]} aria-hidden="true"
    ></span>
    <h1>{approved ? "Your device is connected" : "Device not connected"}</h1>
    <p class="muted">
      {approved
        ? "You can close this window."
        : "The device didn't get access. You can close this window."}
    </p>
  </main>
{:else if device && deviceStep}
  <DeviceActivationView {csrf} {deviceStep} />
{:else if login}
  <SignInView
    {csrf}
    {transaction}
    {query}
    {brand}
    {theme}
    {failureReference}
    {providers}
    {localIdentity}
    {refusal}
    {signUp}
    {passwordMinLength}
    {providerError}
  />
{:else if selectingWorkspace && workspaceSelection}
  <WorkspaceSelectView
    {csrf}
    {transaction}
    {query}
    {failureReference}
    selection={workspaceSelection}
  />
{:else if view}
  <ConsentView {csrf} {transaction} {query} {view} {confirmAccount} />
{:else}
  <main class="card narrow center" aria-busy="true">
    <span class="spinner" aria-hidden="true"></span>
    <p class="muted" role="status">Loading…</p>
  </main>
{/if}

{#if theme.copy.footer}<footer class="portal-footer">
    {theme.copy.footer}
  </footer>{/if}
