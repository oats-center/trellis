<script lang="ts">
  import { isErr } from "@oatscenter/result";
  import { newId } from "@oatscenter/trellis";
  import { apis } from "$lib/trellis-apis";
  import { getConsoleAuthority } from "$lib/console/authority.svelte.ts";
  import { onMount } from "svelte";
  import { catalogPage, traverseAll } from "$lib/console/paging.ts";
  import {
    draftConflicts,
    rebaseDraft,
    settleConflict,
  } from "$lib/console/draft.ts";
  import {
    getInitials,
    getRoleLabel,
    isAdministrativeCapability,
  } from "$lib/control-panel.ts";
  import { errorMessage, formatDate } from "$lib/format";
  import { classifyMutationError } from "$lib/console/mutation.ts";
  import { getNotifications } from "$lib/notifications.svelte";
  import { getChangeAccess } from "$lib/console/change_access.ts";
  import { signInRows as signInRowsFor } from "$lib/console/sign_in_rows.ts";
  import DraftConflicts from "$lib/components/DraftConflicts.svelte";
  import LoadingState from "$lib/components/LoadingState.svelte";
  import Notice from "$lib/components/Notice.svelte";
  import ConfirmationModal from "$lib/components/ConfirmationModal.svelte";
  import PageToolbar from "$lib/components/PageToolbar.svelte";
  import Panel from "$lib/components/Panel.svelte";
  import { getAuthenticatedUser, getTrellis } from "$lib/trellis";

  type IdentityRecord = apis.auth.UserIdentitiesListOutput["items"][number];
  const trellis = getTrellis();
  const authority = getConsoleAuthority();
  const notifications = getNotifications();

  let loading = $state(true);
  const changeAccess = getChangeAccess();
  let error = $state<string | null>(null);
  let user = $state.raw<apis.auth.UsersResolveOutput["user"] | null>(null);
  const administration = $derived(
    (authority.authority?.capabilities ?? []).filter(({ capabilityId }) =>
      isAdministrativeCapability(capabilityId),
    ),
  );
  let identities = $state.raw<IdentityRecord[]>([]);
  let identitiesPanelError = $state<string | null>(null);
  let linkPending = $state(false);
  let linkProviders = $state.raw<{ providerId: string; title: string }[]>([]);
  let unlinkPending = $state<string | null>(null);
  let confirmationModal: ConfirmationModal | undefined = $state();
  /** Every linked identity, grouped by provider, plus providers to connect. */
  const signInRows = $derived(signInRowsFor(linkProviders, identities));
  let linkError = $state<string | null>(null);
  let linkUncertain = $state(false);
  let passwordChangePending = $state(false);
  let passwordChangeError = $state<string | null>(null);
  let passwordChangeUncertain = $state(false);
  let passwordDialog: HTMLDialogElement | undefined = $state();
  let currentPassword = $state("");
  let newPassword = $state("");
  let confirmNewPassword = $state("");
  type ProfileDraft = {
    displayName: string;
    givenName: string;
    familyName: string;
    email: string;
  };
  const PROFILE_LABELS: Record<keyof ProfileDraft, string> = {
    displayName: "Display name",
    givenName: "Given name",
    familyName: "Family name",
    email: "Email",
  };
  let profileName = $state("");
  let givenName = $state("");
  let familyName = $state("");
  let email = $state("");
  let profileBase = $state<ProfileDraft>({
    displayName: "",
    givenName: "",
    familyName: "",
    email: "",
  });
  let picturePending = $state(false);
  const pictureProviderId = $derived(user?.account?.pictureProviderId);
  const pictureProviderTitle = $derived(
    linkProviders.find((item) => item.providerId === pictureProviderId)
      ?.title ?? "your OIDC sign-in",
  );
  let profilePending = $state(false);
  let profileUncertain = $state(false);
  let profileError = $state<string | null>(null);

  const hasLocalIdentity = $derived(user?.account?.hasLocalPassword ?? false);
  const capabilityCount = $derived(administration.length);
  const accountRole = $derived(
    getRoleLabel({ capabilities: authority.authority?.capabilities ?? [] }),
  );
  const profileDraft = $derived<ProfileDraft>({
    displayName: profileName,
    givenName,
    familyName,
    email,
  });
  const savedProfile = $derived<ProfileDraft>(profileValues(user));
  const profileConflictList = $derived(
    user
      ? draftConflicts(
          { draft: profileDraft, base: profileBase },
          savedProfile,
        ).map((field) => ({
          field,
          label: PROFILE_LABELS[field],
          mine: profileDraft[field] || "Empty",
          saved: savedProfile[field] || "Empty",
        }))
      : [],
  );

  function profileValues(
    current: apis.auth.UsersResolveOutput["user"] | null,
  ): ProfileDraft {
    return {
      displayName: current?.displayName ?? "",
      givenName: current?.givenName ?? "",
      familyName: current?.familyName ?? "",
      email: current?.email ?? "",
    };
  }

  function applyProfileDraft(draft: ProfileDraft, base: ProfileDraft): void {
    profileName = draft.displayName;
    givenName = draft.givenName;
    familyName = draft.familyName;
    email = draft.email;
    profileBase = base;
  }

  function resetPasswordFields(): void {
    passwordChangeError = null;
    currentPassword = "";
    newPassword = "";
    confirmNewPassword = "";
  }

  function openPasswordModal(): void {
    resetPasswordFields();
    passwordDialog?.showModal();
  }

  function closePasswordModal(): void {
    if (passwordChangePending) return;
    passwordDialog?.close();
  }

  function handlePasswordCancel(event: Event): void {
    if (passwordChangePending) event.preventDefault();
  }

  /** Show a linked provider's picture, or the Gravatar for the email with `null`. */
  async function usePicture(providerId: string | null) {
    if (!user?.account || picturePending) return;
    picturePending = true;
    profileError = null;
    try {
      const response = await trellis
        .usersProfileUpdate({
          ...(providerId
            ? {
                pictureProviderId: apis.auth.API.actions[
                  "rpc:Users.Profile.Update"
                ].input.decode({
                  pictureProviderId: providerId,
                  expectedRevision: user.account.profileRevision,
                  idempotencyKey: newId("idempotencyKey"),
                }).pictureProviderId,
              }
            : { useGravatar: true }),
          expectedRevision: user.account.profileRevision,
          idempotencyKey: newId("idempotencyKey"),
        })
        .orThrow();
      user = response.user;
      notifications.success("Your picture was changed.", "Profile updated");
      await authority.reload();
    } catch (cause) {
      if (classifyMutationError(cause).kind === "unknown") {
        notifications.error(
          "We couldn't confirm the change. Refresh before trying again.",
          "Picture not changed",
        );
        return;
      }
      // A refusal means the profile changed since it was read; show it as it
      // is now, and keep saying why.
      profileError = errorMessage(cause);
      await rereadAccount();
    } finally {
      picturePending = false;
    }
  }

  async function removeIdentity(identity: IdentityRecord, title: string) {
    if (unlinkPending) return;
    const confirmed = await confirmationModal?.confirm({
      title: `Disconnect ${title}?`,
      message: `You will no longer be able to sign in with the ${title} account ${identity.subject}.`,
      confirmLabel: "Disconnect",
    });
    if (!confirmed) return;
    unlinkPending = identity.identityId;
    linkError = null;
    linkUncertain = false;
    try {
      await trellis
        .userIdentitiesUnlink({
          identityId: identity.identityId,
          idempotencyKey: newId("idempotencyKey"),
        })
        .orThrow();
      notifications.success(`${title} disconnected`);
      await loadProfile();
    } catch (e) {
      linkUncertain = classifyMutationError(e).kind === "unknown";
      linkError = linkUncertain
        ? "We couldn't confirm the disconnect. Refresh before trying again."
        : errorMessage(e);
      // A refusal means the sign-in methods changed since they were read;
      // show them as they are now.
      if (!linkUncertain) await loadSignIn();
    } finally {
      unlinkPending = null;
    }
  }

  async function createIdentityLink(providerId: string) {
    if (linkPending) return;
    linkPending = true;
    linkError = null;
    linkUncertain = false;
    try {
      const input = apis.auth.API.actions[
        "rpc:Users.IdentityLink.Create"
      ].input.decode({
        providerId,
        idempotencyKey: newId("idempotencyKey"),
      });
      const response = await trellis.usersIdentityLinkCreate(input).orThrow();
      window.location.assign(response.authorizationUrl);
    } catch (e) {
      if (classifyMutationError(e).kind === "unknown") {
        linkUncertain = true;
        linkError =
          "The link flow outcome is unknown. Reload and check before starting another.";
        return;
      }
      linkError = errorMessage(e);
      notifications.error(linkError, "Connect login failed");
    } finally {
      linkPending = false;
    }
  }

  async function changePassword() {
    if (passwordChangePending) return;
    passwordChangePending = true;
    passwordChangeError = null;
    passwordChangeUncertain = false;
    try {
      if (!currentPassword || !newPassword) {
        passwordChangeError = "Enter your current password and a new password.";
        return;
      }
      if (newPassword !== confirmNewPassword) {
        passwordChangeError = "The new password fields do not match.";
        return;
      }

      await trellis
        .usersPasswordChange({
          currentPassword,
          idempotencyKey: newId("idempotencyKey"),
          newPassword,
        })
        .orThrow();
      resetPasswordFields();
      passwordDialog?.close();
      notifications.success(
        "Password changed. Other sessions may need to sign in again.",
        "Password changed",
      );
    } catch (e) {
      if (classifyMutationError(e).kind === "unknown") {
        passwordChangeUncertain = true;
        passwordChangeError =
          "The password change outcome is unknown. Other sessions may already be signed out. Try signing in with the new password before attempting another change.";
        return;
      }
      passwordChangeError = errorMessage(e);
      notifications.error(passwordChangeError, "Password change failed");
    } finally {
      passwordChangePending = false;
    }
  }

  function settleProfileConflict(field: string, choice: "keep" | "take"): void {
    const settled = settleConflict(
      { draft: profileDraft, base: profileBase },
      savedProfile,
      field as keyof ProfileDraft,
      choice,
    );
    applyProfileDraft(settled.draft, settled.base);
  }

  async function saveProfile(event: SubmitEvent) {
    event.preventDefault();
    if (
      !user?.account ||
      profilePending ||
      profileUncertain ||
      profileConflictList.length > 0
    )
      return;
    profilePending = true;
    profileError = null;
    const trimmedGiven = givenName.trim();
    const trimmedFamily = familyName.trim();
    const trimmedEmail = email.trim();
    try {
      const response = await trellis
        .usersProfileUpdate({
          displayName:
            profileName !== user.displayName ? profileName : undefined,
          givenName:
            trimmedGiven && givenName !== (user.givenName ?? "")
              ? givenName
              : undefined,
          clearGivenName: !trimmedGiven && !!user.givenName ? true : undefined,
          familyName:
            trimmedFamily && familyName !== (user.familyName ?? "")
              ? familyName
              : undefined,
          clearFamilyName:
            !trimmedFamily && !!user.familyName ? true : undefined,
          email:
            trimmedEmail && email !== (user.email ?? "") ? email : undefined,
          clearEmail: !trimmedEmail && !!user.email ? true : undefined,
          expectedRevision: user.account.profileRevision,
          idempotencyKey: newId("idempotencyKey"),
        })
        .orThrow();
      user = response.user;
      const saved = profileValues(response.user);
      applyProfileDraft(saved, saved);
      notifications.success("Your profile was saved.", "Profile updated");
      await authority.reload();
    } catch (cause) {
      profileUncertain = classifyMutationError(cause).kind === "unknown";
      profileError = profileUncertain
        ? "The outcome is unknown. Refresh your profile before saving again."
        : errorMessage(cause);
      // A refusal means the profile changed since it was read, such as a
      // save from another session; reread it and keep what was typed.
      if (!profileUncertain) await rereadAccount();
    } finally {
      profilePending = false;
    }
  }

  // Rereads the account after a refused change, such as one saved from
  // another session, without replacing what was typed into the form. A failed
  // reread leaves the account as shown; the refusal's message stays.
  async function rereadAccount(): Promise<void> {
    const me = await getAuthenticatedUser(trellis).catch(() => null);
    if (!me) return;
    const rebased = rebaseDraft(
      { draft: profileDraft, base: profileBase },
      profileValues(me.user),
    );
    user = me.user;
    applyProfileDraft(rebased.draft, rebased.base);
  }

  // Reads how the account signs in. The sign-in panel reports its own
  // failure: it must not erase the account information.
  function loadSignIn(): Promise<void> {
    return Promise.all([
      trellis.usersIdentityLinkProviders({}).take(),
      traverseAll<IdentityRecord>(async (pageRequest) => {
        const response = await trellis
          .userIdentitiesList({
            page: catalogPage(pageRequest.cursor),
          })
          .take();
        if (isErr(response)) throw response;
        return { items: response.items, cursor: response.page.nextCursor };
      }),
    ]).then(
      ([offered, identitiesResult]) => {
        identitiesPanelError = null;
        if (isErr(offered)) {
          identitiesPanelError = errorMessage(offered);
          return;
        }
        linkProviders = offered.providers;
        if (!identitiesResult.complete) {
          identitiesPanelError = errorMessage(identitiesResult.error);
          return;
        }
        identities = [...identitiesResult.items];
      },
      (cause: unknown) => {
        identitiesPanelError = errorMessage(cause);
      },
    );
  }

  async function loadProfile() {
    loading = true;
    error = null;
    // The account and how it signs in load together.
    const signIn = loadSignIn();
    try {
      const me = await getAuthenticatedUser(trellis);
      user = me.user;
      const saved = profileValues(me.user);
      applyProfileDraft(saved, saved);
      profileError = null;
      profileUncertain = false;
      await signIn;
      if (!me.user) identities = [];
    } catch (e) {
      error = errorMessage(e);
    } finally {
      loading = false;
    }
  }

  onMount(() => {
    void loadProfile();
  });
</script>

{#if loading}
  <Panel><LoadingState label="Loading account" /></Panel>
{:else if error}
  <Notice variant="error" class="mb-4">{error}</Notice>
{:else if user}
  <section class="space-y-4">
    <PageToolbar
      title="Your account"
      description="Your profile and how you sign in."
    />

    <div class="rounded-box border border-base-300 bg-base-100 p-4">
      <div
        class="flex flex-col gap-3 md:flex-row md:items-center md:justify-between"
      >
        <div class="flex min-w-0 items-start gap-3">
          <div class="avatar avatar-placeholder">
            <div
              class="relative w-12 rounded-full bg-neutral text-neutral-content"
            >
              <span class="text-base" aria-label="Profile initials"
                >{getInitials(user)}</span
              >
              {#if user.avatarUrl}
                {#key user.avatarUrl}
                  <img
                    src={user.avatarUrl}
                    alt=""
                    width="48"
                    height="48"
                    class="absolute inset-0 h-full w-full object-cover"
                    referrerpolicy="no-referrer"
                    onerror={(event) => {
                      event.currentTarget.setAttribute("hidden", "");
                    }}
                  />
                {/key}
              {/if}
            </div>
          </div>
          <div class="min-w-0 space-y-1">
            <div class="flex flex-wrap items-center gap-2">
              <h2 class="truncate text-xl font-semibold">{user.displayName}</h2>
              <span class="badge badge-neutral badge-sm">{accountRole}</span>
            </div>
            <p class="truncate text-sm text-base-content/70">
              {user.account?.username ?? ""}
            </p>
            {#if user.email}<p class="truncate text-sm text-base-content/70">
                {user.email}
              </p>{/if}
          </div>
        </div>
      </div>
    </div>

    <Panel title="Profile">
      <p class="mb-4 text-sm text-base-content/70">
        Apps you allow to see the user directory can see your name, email, and
        picture.
      </p>
      <form class="space-y-4" onsubmit={saveProfile}>
        <fieldset
          class="grid gap-4 sm:grid-cols-2"
          disabled={profilePending || profileUncertain}
        >
          <label class="form-control"
            ><span class="trellis-field-label">Display name</span><input
              class="input input-bordered input-sm w-full"
              required
              maxlength="256"
              bind:value={profileName}
            /></label
          >
          <div class="form-control">
            <label for="profile-email" class="trellis-field-label">Email</label
            ><input
              id="profile-email"
              aria-describedby="profile-email-help"
              class="input input-bordered input-sm w-full"
              type="email"
              maxlength="320"
              bind:value={email}
            /><span
              id="profile-email-help"
              class="mt-1 text-xs text-base-content/60"
              >{user.emailVerified
                ? "Verified by your OIDC sign-in. Changing it removes the verification."
                : "Not verified."}</span
            >
            <span class="mt-1 text-xs text-base-content/60">
              {#if pictureProviderId}
                Your picture comes from {pictureProviderTitle}.
                <button
                  type="button"
                  class="link"
                  disabled={picturePending}
                  onclick={() => void usePicture(null)}
                  >Use your Gravatar instead</button
                >
              {:else}
                Your picture is the Gravatar for this email.
              {/if}
            </span>
          </div>
          <label class="form-control"
            ><span class="trellis-field-label">Given name</span><input
              class="input input-bordered input-sm w-full"
              maxlength="256"
              bind:value={givenName}
            /></label
          >
          <label class="form-control"
            ><span class="trellis-field-label">Family name</span><input
              class="input input-bordered input-sm w-full"
              maxlength="256"
              bind:value={familyName}
            /></label
          >
        </fieldset>
        <DraftConflicts
          conflicts={profileConflictList}
          disabled={profilePending}
          onsettle={settleProfileConflict}
        />
        {#if profileError}<Notice variant="error">{profileError}</Notice>{/if}
        <button
          type="submit"
          class="btn btn-primary btn-sm"
          disabled={profilePending ||
            profileUncertain ||
            !user.account ||
            profileConflictList.length > 0}
          >{profilePending ? "Saving…" : "Save profile"}</button
        >
      </form>
    </Panel>

    <Panel title="Sign-in">
      <div class="divide-y divide-base-300">
        <section class="py-4 first:pt-0">
          <div class="grid gap-3 lg:grid-cols-[14rem_minmax(0,1fr)]">
            <div>
              <h3 class="font-semibold">How you sign in</h3>
              <p class="mt-1 text-sm text-base-content/60">
                Ways you can sign in to this account.
              </p>
            </div>
            <div class="space-y-3">
              {#if linkError}<Notice
                  variant={linkUncertain ? "warning" : "error"}
                  class="text-sm"
                  role="alert">{linkError}</Notice
                >{/if}
              {#if identitiesPanelError}
                <Notice variant="warning" class="text-sm">
                  Sign-in methods couldn't be loaded: {identitiesPanelError}
                  <button
                    class="btn btn-ghost btn-xs ml-2"
                    type="button"
                    onclick={loadProfile}>Retry</button
                  >
                </Notice>
              {/if}

              <div
                class="divide-y divide-base-300 rounded-box border border-base-300"
              >
                <div
                  class="flex flex-wrap items-center justify-between gap-3 p-3"
                >
                  <div class="min-w-0">
                    <div class="font-medium">Username and password</div>
                    <div class="text-xs text-base-content/60">
                      {hasLocalIdentity
                        ? "Set"
                        : "Not set: this account signs in with an OIDC account only"}
                    </div>
                  </div>
                  {#if hasLocalIdentity}
                    <button
                      class="btn btn-outline btn-sm"
                      type="button"
                      onclick={openPasswordModal}>Change password</button
                    >
                  {/if}
                </div>
                {#each signInRows as row (row.key)}
                  <div
                    class="flex flex-wrap items-center justify-between gap-3 p-3"
                  >
                    <div class="min-w-0">
                      <div class="font-medium">{row.title}</div>
                      {#if row.identity}
                        <div class="text-xs text-base-content/60">
                          Connected as <span class="trellis-identifier"
                            >{row.identity.subject}</span
                          >
                          · since {formatDate(row.identity.linkedAt)}
                        </div>
                      {:else}
                        <div class="text-xs text-base-content/60">
                          {row.another
                            ? "You can connect another account too"
                            : "Not connected"}
                        </div>
                      {/if}
                    </div>
                    {#if row.identity}
                      <div class="flex flex-wrap items-center gap-2">
                        {#if row.providerId && row.providerId === pictureProviderId}
                          <span class="badge badge-ghost">Profile image</span>
                        {:else if row.providerId}
                          <button
                            class="btn btn-ghost btn-sm"
                            type="button"
                            disabled={picturePending}
                            onclick={() =>
                              row.providerId && void usePicture(row.providerId)}
                            >Use profile image</button
                          >
                        {/if}
                        <button
                          class="btn btn-outline btn-sm"
                          type="button"
                          disabled={unlinkPending !== null}
                          onclick={() =>
                            row.identity &&
                            void removeIdentity(row.identity, row.title)}
                          >{unlinkPending === row.identity.identityId
                            ? "Disconnecting..."
                            : "Disconnect"}</button
                        >
                      </div>
                    {:else if row.providerId}
                      <button
                        class="btn btn-outline btn-sm"
                        type="button"
                        disabled={linkPending}
                        onclick={() =>
                          row.providerId &&
                          void createIdentityLink(row.providerId)}
                        >{linkPending
                          ? "Opening..."
                          : row.another
                            ? "Connect another"
                            : "Connect"}</button
                      >
                    {/if}
                  </div>
                {:else}
                  <p class="p-3 text-sm text-base-content/60">
                    OIDC sign-in isn't set up on this Trellis.
                  </p>
                {/each}
              </div>
            </div>
          </div>
        </section>

        <section class="py-4 last:pb-0">
          <div class="grid gap-3 lg:grid-cols-[14rem_minmax(0,1fr)]">
            <div>
              <h3 class="font-semibold">What you can do</h3>
              <p class="mt-1 text-sm text-base-content/60">
                Administrator powers you allowed the Console to use.
              </p>
            </div>
            <div class="space-y-2">
              <div
                class="flex flex-col gap-2 sm:flex-row sm:items-center sm:justify-between"
              >
                <div>
                  <p class="font-medium">{accountRole}</p>
                  <p class="text-sm text-base-content/60">
                    {capabilityCount
                      ? `${capabilityCount} administrator ${capabilityCount === 1 ? "power" : "powers"} allowed.`
                      : "No administrator powers allowed."}
                  </p>
                </div>
                <button
                  type="button"
                  class="btn btn-outline btn-sm"
                  onclick={() => void changeAccess()}>Change access</button
                >
              </div>
            </div>
          </div>
        </section>
      </div>
    </Panel>
  </section>
{/if}

<dialog
  bind:this={passwordDialog}
  class="modal modal-bottom sm:modal-middle"
  aria-labelledby="password-change-title"
  oncancel={handlePasswordCancel}
  onclose={resetPasswordFields}
>
  <div class="modal-box relative w-full max-w-md border border-base-300 p-0">
    <div
      class="flex items-start justify-between gap-3 border-b border-base-300 p-4"
    >
      <div>
        <h3 id="password-change-title" class="font-semibold">
          Change password
        </h3>
        <p class="mt-1 text-sm text-base-content/60">
          Use your current password to update this account.
        </p>
      </div>
      <button
        class="btn btn-ghost btn-sm btn-square"
        type="button"
        aria-label="Cancel password change"
        onclick={closePasswordModal}
        disabled={passwordChangePending}>✕</button
      >
    </div>
    <form
      class="grid gap-3 p-4"
      onsubmit={(event) => {
        event.preventDefault();
        void changePassword();
      }}
    >
      <label class="form-control w-full">
        <span class="label py-1"
          ><span class="label-text text-xs">Current password</span></span
        >
        <input
          class="input input-bordered input-sm"
          type="password"
          bind:value={currentPassword}
          autocomplete="current-password"
          required
        />
      </label>
      <label class="form-control w-full">
        <span class="label py-1"
          ><span class="label-text text-xs">New password</span></span
        >
        <input
          class="input input-bordered input-sm"
          type="password"
          bind:value={newPassword}
          autocomplete="new-password"
          required
        />
      </label>
      <label class="form-control w-full">
        <span class="label py-1"
          ><span class="label-text text-xs">Confirm new password</span></span
        >
        <input
          class="input input-bordered input-sm"
          type="password"
          bind:value={confirmNewPassword}
          autocomplete="new-password"
          required
        />
      </label>
      {#if passwordChangeError}<Notice
          variant={passwordChangeUncertain ? "warning" : "error"}
          class="text-sm"
          role="alert">{passwordChangeError}</Notice
        >{/if}
      <div class="flex justify-end gap-2 pt-1">
        <button
          class="btn btn-ghost btn-sm"
          type="button"
          onclick={closePasswordModal}
          disabled={passwordChangePending}>Cancel</button
        >
        <button
          class="btn btn-primary btn-sm"
          type="submit"
          disabled={passwordChangePending}
          >{passwordChangePending ? "Changing..." : "Change password"}</button
        >
      </div>
    </form>
  </div>
  <form method="dialog" class="modal-backdrop">
    <button disabled={passwordChangePending}>Cancel</button>
  </form>
</dialog>

<ConfirmationModal bind:this={confirmationModal} />
