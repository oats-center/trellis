<script lang="ts">
  import { onMount, untrack } from "svelte";
  import { ulid } from "ulid";
  import {
    errorReference,
    type Provider,
    type Refusal,
    type SignIn,
  } from "../portal_types";
  import {
    knownAs,
    normalizeEnrollmentCode,
    readableName,
    readCsrf,
    type EnrollmentReview,
  } from "./portal_helpers";
  import SwitchAccountForm from "./SwitchAccountForm.svelte";
  import UpstreamRefusalAlert from "./UpstreamRefusalAlert.svelte";

  interface Props {
    csrf: string;
    reviewId: string;
    query: URLSearchParams;
    failureReference: string | null;
    initialProviders: Provider[];
    initialLocalIdentity: boolean;
    initialRefusal: Refusal | undefined;
    onCsrfRenewed: (token: string) => void;
  }

  let {
    csrf,
    reviewId,
    query,
    failureReference,
    initialProviders,
    initialLocalIdentity,
    initialRefusal,
    onCsrfRenewed,
  }: Props = $props();

  // The code survives the sign-in round trip so people type it once.
  const codeKey = $derived(`trellis.device-review.${reviewId}`);
  let enrollmentCode = $state(
    untrack(() =>
      normalizeEnrollmentCode(
        sessionStorage.getItem(`trellis.device-review.${reviewId}`) ?? "",
      ),
    ),
  );
  let enrollmentReview = $state.raw<EnrollmentReview | null>(null);
  let enrollmentStep = $state<"code" | "login" | "review">("code");
  let enrollmentError = $state("");
  let enrollmentBusy = $state(false);
  let providers = $state.raw<Provider[]>(untrack(() => initialProviders));
  let localIdentity = $state(untrack(() => initialLocalIdentity));
  let refusal = $state.raw<Refusal | undefined>(untrack(() => initialRefusal));
  // IDs carry their kind's prefix: `IK` an idempotency key.
  const decisionKey = `IK${ulid()}`;

  async function inspectEnrollment(): Promise<void> {
    if (enrollmentBusy) return;
    enrollmentCode = normalizeEnrollmentCode(enrollmentCode);
    enrollmentBusy = true;
    enrollmentError = "";
    sessionStorage.setItem(codeKey, enrollmentCode);
    const postInspect = (token: string) =>
      fetch(`/portal/device-review/inspect`, {
        method: "POST",
        credentials: "same-origin",
        cache: "no-store",
        body: new URLSearchParams({
          csrf: token,
          review_id: reviewId,
          code: enrollmentCode,
        }),
      });
    try {
      let currentCsrf = csrf;
      let response = await postInspect(currentCsrf);
      if (!response.ok) {
        const body = await response.json().catch(() => null);
        const shouldRenewCsrf =
          response.status === 401 ||
          (response.status === 400 && body?.error === "invalid_request") ||
          (response.status === 403 && body?.error !== "code_mismatch");
        if (shouldRenewCsrf) {
          const renewed = await fetch(`/portal/csrf`, {
            method: "POST",
            credentials: "same-origin",
            cache: "no-store",
          });
          if (renewed.ok) {
            currentCsrf = readCsrf();
            onCsrfRenewed(currentCsrf);
            response = await postInspect(currentCsrf);
          }
        }
      }
      if (response.status === 401) {
        await startSignIn();
        return;
      }
      if (response.status === 403) {
        enrollmentError =
          "That code doesn't match this request. Check the device and try again.";
        return;
      }
      if (!response.ok) {
        const reference = errorReference(
          response.headers.get("Trellis-Reference"),
        );
        enrollmentError = reference
          ? `Something went wrong on the server. Reference: ${reference}`
          : "This request isn't available right now. Try again.";
        return;
      }
      enrollmentReview = await response.json();
      enrollmentStep = "review";
    } catch {
      enrollmentError = "This request isn't available right now. Try again.";
    } finally {
      enrollmentBusy = false;
    }
  }

  async function startSignIn(): Promise<void> {
    try {
      const response = await fetch(
        `/portal/providers?review=${encodeURIComponent(reviewId)}`,
        {
          credentials: "same-origin",
          cache: "no-store",
        },
      );
      if (response.ok) {
        const result: SignIn = await response.json();
        providers = result.providers;
        localIdentity = result.localIdentity;
        refusal = result.refusal;
        // The code is already in this tab's storage. Keep failures here for
        // an explicit retry instead of starting another provider round trip.
        if (
          !localIdentity &&
          providers.length === 1 &&
          !query.has("error") &&
          !refusal
        ) {
          location.replace(
            `/portal/oidc/${encodeURIComponent(providers[0].providerId)}/begin?review=${encodeURIComponent(reviewId)}`,
          );
          return;
        }
      }
    } catch {
      // Keep the sign-in methods that came with the page.
    }
    enrollmentStep = "login";
  }

  onMount(() => {
    if (
      query.get("error") === "login_failed" ||
      query.get("error") === "upstream_login_failed"
    )
      void startSignIn();
    else if (enrollmentCode) void inspectEnrollment();
  });
</script>

{#snippet signedIn(parts: string[])}
  {#if parts.length}<p class="muted">
      Signed in as <strong>{parts[0]}</strong
      >{#if parts[1]}{" "}({parts[1]}){/if}
    </p>{/if}
{/snippet}

<main class="card narrow">
  <h1>Approve a device</h1>
  {#if query.get("error") === "not_allowed"}
    <p class="alert error" role="alert">
      Your account can't approve devices. Ask an administrator.
    </p>
  {:else if query.get("error") === "changed"}
    <p class="alert" role="alert">
      This request changed or was already decided. Check it again.
    </p>
  {:else if failureReference}
    <p class="alert error" role="alert">
      Something went wrong on the server. Try again.
      <span class="refusal-code">Reference: {failureReference}</span>
    </p>
  {:else if query.get("error") === "unavailable" || query.get("error") === "invalid"}
    <p class="alert error" role="alert">Something went wrong. Try again.</p>
  {/if}
  {#if enrollmentStep === "review" && enrollmentReview}
    {@const pending = enrollmentReview.state === "pending"}
    {@render signedIn(knownAs(enrollmentReview.signedInAs))}
    <SwitchAccountForm {csrf} field="review" value={reviewId} />
    <p class="muted">Check that this is the device in front of you.</p>
    <dl class="device-details">
      <dt>Device</dt>
      <dd>{enrollmentReview.deviceName}</dd>
      <dt>Type</dt>
      <dd>{readableName(enrollmentReview.deviceType)}</dd>
      <dt>Software</dt>
      <dd>{readableName(enrollmentReview.participantId)}</dd>
      <dt>Code</dt>
      <dd><code>{enrollmentCode.toUpperCase()}</code></dd>
    </dl>
    {#if !pending}
      <p class="alert" role="status">
        {enrollmentReview.state === "approved"
          ? "This device is already approved."
          : enrollmentReview.state === "rejected"
            ? "This request was rejected."
            : "This request has expired. Start again on the device."}
      </p>
    {:else if !enrollmentReview.canDecide}
      <p class="alert" role="status">
        Your account can't approve devices. Ask an administrator to open this
        link.
      </p>
    {:else}
      {#if enrollmentReview.roles?.length}
        <h2>Access for this device</h2>
        {#each enrollmentReview.roles as role (role.roleId)}
          <p>
            <strong>{role.title}</strong> · {role.required
              ? "Required"
              : "Optional"}{role.available ? "" : " · Unavailable"}<br
            />{role.description}
          </p>
        {/each}
      {/if}
      <form method="post" action={`/portal/device-review/decide`}>
        <input type="hidden" name="csrf" value={csrf} />
        <input type="hidden" name="review_id" value={reviewId} />
        <input type="hidden" name="code" value={enrollmentCode} />
        <input
          type="hidden"
          name="revision"
          value={enrollmentReview.revision}
        />
        <input type="hidden" name="idempotency_key" value={decisionKey} />
        <div class="actions">
          <button name="decision" value="declined" type="submit">Reject</button>
          <button name="decision" value="approved" type="submit" class="primary"
            >Approve</button
          >
        </div>
      </form>
    {/if}
  {:else if enrollmentStep === "login"}
    <p class="muted">Sign in to approve this device.</p>
    {#if query.get("error") === "login_failed"}
      <p class="alert error" role="alert">
        That username and password didn't match. Try again.
      </p>
    {/if}
    {#if query.get("error") === "upstream_login_failed"}
      <UpstreamRefusalAlert {refusal} />
    {/if}
    {#if providers.length}
      <div class="providers">
        {#each providers as provider (provider.providerId)}
          <a
            class="button block"
            href={`/portal/oidc/${encodeURIComponent(provider.providerId)}/begin?review=${encodeURIComponent(reviewId)}`}
          >
            Continue with {provider.displayName}
          </a>
        {/each}
      </div>
      {#if localIdentity}<p class="divider"><span>or</span></p>{/if}
    {/if}
    {#if localIdentity}<form
        method="post"
        action={`/portal/device-review/login`}
      >
        <input type="hidden" name="csrf" value={csrf} />
        <input type="hidden" name="review_id" value={reviewId} />
        <label class="field" for="enrollment-username">Username</label>
        <input
          id="enrollment-username"
          name="username"
          type="text"
          autocomplete="username"
          autocapitalize="none"
          spellcheck="false"
          required
        />
        <label class="field" for="enrollment-password">Password</label>
        <input
          id="enrollment-password"
          name="password"
          type="password"
          autocomplete="current-password"
          required
        />
        <button class="primary block" type="submit">Sign in</button>
      </form>{/if}
  {:else}
    <p class="muted">Enter the code shown on the device.</p>
    <form
      onsubmit={(event) => {
        event.preventDefault();
        void inspectEnrollment();
      }}
    >
      <label class="field" for="enrollment-code">Code</label>
      <input
        id="enrollment-code"
        class="code-input"
        type="text"
        bind:value={
          () => enrollmentCode,
          (value) => (enrollmentCode = normalizeEnrollmentCode(value))
        }
        maxlength="16"
        autocomplete="off"
        autocapitalize="characters"
        spellcheck="false"
        required
      />
      {#if enrollmentError}<p class="alert error" role="alert">
          {enrollmentError}
        </p>{/if}
      <button
        class="primary block"
        type="submit"
        disabled={enrollmentBusy || enrollmentCode.length !== 8}
        >Continue</button
      >
    </form>
  {/if}
</main>
