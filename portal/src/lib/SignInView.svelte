<script lang="ts">
  import { untrack } from "svelte";
  import type { Provider, Refusal, SignIn, Theme } from "../portal_types";
  import UpstreamRefusalAlert from "./UpstreamRefusalAlert.svelte";

  interface Props {
    csrf: string;
    transaction: string;
    query: URLSearchParams;
    brand: string;
    theme: Theme;
    failureReference: string | null;
    providers: Provider[];
    localIdentity: boolean;
    refusal: Refusal | undefined;
    signUp: SignIn["signUp"];
    passwordMinLength: number | null;
    providerError: boolean;
  }

  let {
    csrf,
    transaction,
    query,
    brand,
    theme,
    failureReference,
    providers,
    localIdentity,
    refusal,
    signUp,
    passwordMinLength,
    providerError,
  }: Props = $props();

  // Auth counts a password's characters as Unicode code points, so a string's
  // spread length, not the UTF-16 count HTML minlength uses.
  let signUpPassword = $state("");
  // Why the typed password can't be used: too short in characters, or past
  // Auth's 4096-byte limit, which maxlength (UTF-16 units) doesn't catch.
  let passwordProblem = $state<string | null>(null);
  let creating = $state(untrack(() => query.get("sign_up") === "1"));
</script>

{#if creating && signUp.password}
  <main class="card narrow">
    <h1>Create your account</h1>
    <p class="muted">You'll use it to sign in to {brand}.</p>
    {#if query.get("error") === "sign_up_taken"}
      <p class="alert error" role="alert">
        That username is taken. Choose another.
      </p>
    {:else if query.get("error") === "sign_up_invalid"}
      <p class="alert error" role="alert">
        Check your name and username, and use a longer password.
      </p>
    {:else if query.get("error") === "sign_up_failed"}
      <p class="alert error" role="alert">
        Your account wasn't created. Try again.
      </p>
    {:else if failureReference}
      <p class="alert error" role="alert">
        Something went wrong on the server. Try again.
        <span class="refusal-code">Reference: {failureReference}</span>
      </p>
    {/if}
    <form
      method="post"
      action={`/portal/sign-up`}
      onsubmit={(event) => {
        passwordProblem =
          new TextEncoder().encode(signUpPassword).length > 4096
            ? "That password is too long."
            : passwordMinLength !== null &&
                [...signUpPassword].length < passwordMinLength
              ? `Use at least ${passwordMinLength} characters.`
              : null;
        if (passwordProblem) {
          event.preventDefault();
          document.getElementById("password")?.focus();
        }
      }}
    >
      <input type="hidden" name="csrf" value={csrf} />
      <input type="hidden" name="request_id" value={transaction} />
      <label class="field" for="name">Name</label>
      <input id="name" name="name" type="text" autocomplete="name" required />
      <label class="field" for="email">Email (optional)</label>
      <input id="email" name="email" type="email" autocomplete="email" />
      <label class="field" for="username">Username</label>
      <input
        id="username"
        name="username"
        type="text"
        autocomplete="username"
        autocapitalize="none"
        spellcheck="false"
        required
      />
      <label class="field" for="password">Password</label>
      <input
        id="password"
        name="password"
        type="password"
        autocomplete="new-password"
        maxlength="4096"
        bind:value={signUpPassword}
        oninput={() => (passwordProblem = null)}
        aria-invalid={passwordProblem !== null}
        aria-describedby={passwordProblem
          ? "password-error"
          : passwordMinLength
            ? "password-hint"
            : undefined}
        required
      />
      {#if passwordProblem}<p
          class="alert error"
          id="password-error"
          role="alert"
        >
          {passwordProblem}
        </p>{:else if passwordMinLength}<p class="hint" id="password-hint">
          At least {passwordMinLength} characters.
        </p>{/if}
      <button class="primary block" type="submit" disabled={!csrf}
        >Create account</button
      >
    </form>
    <p class="hint">
      Already have an account?
      <button class="link" type="button" onclick={() => (creating = false)}
        >Sign in</button
      >
    </p>
  </main>
{:else}
  <main class="card narrow">
    <h1>{theme.copy.sign_in_title ?? "Sign in"}</h1>
    <p class="muted">
      {theme.copy.sign_in_subtitle ?? `Use your ${brand} account to continue.`}
    </p>
    {#if query.get("error") === "login_failed"}
      <p class="alert error" role="alert">
        That username and password didn't match. Try again.
      </p>
    {:else if query.get("error") === "upstream_login_failed"}
      <UpstreamRefusalAlert {refusal} />
    {:else if failureReference}
      <p class="alert error" role="alert">
        Something went wrong on the server. Try again.
        <span class="refusal-code">Reference: {failureReference}</span>
      </p>
    {/if}
    {#if providers.length}
      <div class="providers">
        {#each providers as provider (provider.providerId)}
          <a
            class="button block"
            href={`/portal/oidc/${encodeURIComponent(provider.providerId)}/begin?transaction=${encodeURIComponent(transaction)}`}
          >
            Continue with {provider.displayName}
          </a>
        {/each}
      </div>
      {#if localIdentity}<p class="divider"><span>or</span></p>{/if}
    {/if}
    {#if providerError}<p class="alert" role="status">
        OIDC sign-in is unavailable right now.
      </p>{/if}
    {#if localIdentity}<form method="post" action={`/portal/login`}>
        <input type="hidden" name="csrf" value={csrf} />
        <input type="hidden" name="request_id" value={transaction} />
        <label class="field" for="username">Username</label>
        <input
          id="username"
          name="username"
          type="text"
          autocomplete="username"
          autocapitalize="none"
          spellcheck="false"
          required
        />
        <label class="field" for="password">Password</label>
        <input
          id="password"
          name="password"
          type="password"
          autocomplete="current-password"
          required
        />
        <button
          class="primary block"
          type="submit"
          disabled={!csrf || !transaction}>Sign in</button
        >
      </form>{/if}
    {#if signUp.password}
      <p class="hint">
        New here?
        <button class="link" type="button" onclick={() => (creating = true)}
          >Create an account</button
        >
      </p>
    {:else if signUp.providers}
      <p class="hint">
        New here? Continue with your OIDC account to create one.
      </p>
    {/if}
  </main>
{/if}
