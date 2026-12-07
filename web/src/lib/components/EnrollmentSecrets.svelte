<script lang="ts">
  import { codecs } from "@oatscenter/trellis/generated";
  import { newId } from "@oatscenter/trellis";
  import { apis } from "$lib/trellis-apis";
  import { getTrellis } from "$lib/trellis";
  import { formatDate } from "$lib/format";
  import { getConsoleAuthority } from "$lib/console/authority.svelte.ts";
  import { canPerform } from "$lib/console/operations.ts";
  import { classifyMutationError } from "$lib/console/mutation.ts";
  import { projectConsoleError } from "$lib/console/display_value.ts";
  import {
    draftConflicts,
    rebaseDraft,
    settleConflict,
  } from "$lib/console/draft.ts";
  import {
    formatLocalDateInput,
    formatRetirementDuration,
    hoursFromRetirementSeconds,
    localDateToExpiry,
    secondsFromRetirementHours,
  } from "$lib/console/enrollment.ts";
  import ActionMenu from "./ActionMenu.svelte";
  import ConfirmationModal from "./ConfirmationModal.svelte";
  import CopyButton from "./CopyButton.svelte";
  import DataTable from "./DataTable.svelte";
  import DraftConflicts from "./DraftConflicts.svelte";
  import Icon from "./Icon.svelte";
  import Notice from "./Notice.svelte";
  import StatusBadge from "./StatusBadge.svelte";

  type Secret = apis.auth.EnrollmentSecretsListOutput["items"][number];
  type Policy = apis.auth.InstancePolicyGetOutput;
  type SecretFormDraft = {
    title: string;
    maxInstances: number;
    perHour: number;
    expires: string;
    currentBuildOnly: boolean;
  };
  type PolicyDraft = {
    retirement: "default" | "off" | "after";
    retirementHours: number;
    provisioned: "default" | "on" | "off";
  };

  const SECRET_LABELS: Record<keyof SecretFormDraft, string> = {
    title: "Title",
    maxInstances: "Instances at once",
    perHour: "New instances an hour",
    expires: "Stops working on",
    currentBuildOnly: "Only the installed build",
  };
  const POLICY_LABELS: Record<keyof PolicyDraft, string> = {
    retirement: "Retire offline instances",
    retirementHours: "Hours offline",
    provisioned: "Added by hand too",
  };

  let {
    deploymentId,
    serviceTitle,
    enabled,
    onchange,
  }: {
    deploymentId: string;
    serviceTitle: string;
    /** Whether the service is enabled; a disabled one refuses enrollment. */
    enabled: boolean;
    /** Called after a change that can affect the instance list. */
    onchange: () => void;
  } = $props();

  const trellis = getTrellis();
  const authority = getConsoleAuthority();
  const ALERTS: Record<Secret["alerts"][number]["kind"], string> = {
    revokedUsed:
      "Someone used it after it was revoked, so a copy is still out there.",
    expiredUsed:
      "Someone used it after it expired, so a copy is still out there.",
    instanceLimit: "It reached its instance limit.",
    rateLimited: "It reached its hourly limit.",
    participantMismatch: "A process of another service tried to use it.",
    buildMismatch: "A process with a different build tried to use it.",
  };

  let secrets = $state.raw<Secret[]>([]);
  let policy = $state.raw<Policy | null>(null);
  let error = $state<string | null>(null);
  let busy = $state(false);
  let issuing = $state(false);
  let editingId = $state<string | null>(null);
  let editingTitle = $state("");
  let confirmationModal: ConfirmationModal | undefined = $state();
  let shown = $state<string | null>(null);
  let form = $state<SecretFormDraft>({
    title: "",
    maxInstances: 20,
    perHour: 100,
    expires: "",
    currentBuildOnly: false,
  });
  let editBase = $state.raw<SecretFormDraft>({
    title: "",
    maxInstances: 20,
    perHour: 100,
    expires: "",
    currentBuildOnly: false,
  });
  let policyLoaded = $state(false);
  let retirement = $state<"default" | "off" | "after">("default");
  let retirementHours = $state(24);
  let savedRetirementSeconds = $state(86400);
  let provisioned = $state<"default" | "on" | "off">("default");
  let policyBase = $state.raw<PolicyDraft>({
    retirement: "default",
    retirementHours: 24,
    provisioned: "default",
  });
  let savedPolicy = $state.raw<PolicyDraft>({
    retirement: "default",
    retirementHours: 24,
    provisioned: "default",
  });

  const live = $derived(secrets.filter((secret) => !secret.revokedAt));
  const alerted = $derived(secrets.filter((secret) => secret.alerts.length));
  const canIssue = $derived(
    canPerform(authority.authority, "enrollmentSecretsIssue"),
  );
  const editing = $derived(
    secrets.find(
      (secret) => secret.secretId === editingId && !secret.revokedAt,
    ) ?? null,
  );
  const minRetirementHours = $derived.by(() => {
    const hours = hoursFromRetirementSeconds(savedRetirementSeconds);
    return hours > 0 && hours < 1 ? hours : 1;
  });

  function secretDraftOf(secret: Secret): SecretFormDraft {
    return {
      title: secret.title,
      maxInstances: secret.maxInstances,
      perHour: secret.enrollmentsPerHour,
      expires: formatLocalDateInput(secret.expiresAt),
      currentBuildOnly: secret.currentBuildOnly,
    };
  }

  function policyDraftOf(read: Policy): {
    draft: PolicyDraft;
    seconds: number;
  } {
    const own = read.deployment;
    const seconds =
      own?.retireOfflineAfterSeconds ??
      read.installation.retireOfflineAfterSeconds;
    return {
      seconds,
      draft: {
        retirement:
          own?.retireOffline === false
            ? "off"
            : own?.retireOfflineAfterSeconds !== undefined
              ? "after"
              : "default",
        retirementHours: hoursFromRetirementSeconds(seconds),
        provisioned:
          own?.retireProvisioned === undefined
            ? "default"
            : own.retireProvisioned
              ? "on"
              : "off",
      },
    };
  }

  function currentPolicy(): PolicyDraft {
    return { retirement, retirementHours, provisioned };
  }

  function applyPolicyDraft(next: PolicyDraft): void {
    retirement = next.retirement;
    retirementHours = next.retirementHours;
    provisioned = next.provisioned;
  }

  function describeSecretField(
    field: keyof SecretFormDraft,
    draft: SecretFormDraft,
  ): string {
    const value = draft[field];
    if (typeof value === "boolean") return value ? "Yes" : "No";
    if (typeof value === "number") return String(value);
    return value || "(none)";
  }

  function describePolicyField(
    field: keyof PolicyDraft,
    draft: PolicyDraft,
  ): string {
    const value = draft[field];
    if (field === "retirement") {
      return value === "default"
        ? "Like other services"
        : value === "after"
          ? "After a set time"
          : "Never";
    }
    if (field === "provisioned") {
      return value === "default"
        ? "Like other services"
        : value === "on"
          ? "Yes"
          : "No";
    }
    return `${value} h`;
  }

  const editConflicts = $derived(
    editing
      ? draftConflicts({ draft: form, base: editBase }, secretDraftOf(editing))
      : [],
  );
  const policyConflicts = $derived(
    policyLoaded
      ? draftConflicts(
          { draft: currentPolicy(), base: policyBase },
          savedPolicy,
        )
      : [],
  );

  function settleEditConflict(field: string, choice: "keep" | "take"): void {
    if (!editing) return;
    const settled = settleConflict(
      { draft: form, base: editBase },
      secretDraftOf(editing),
      field as keyof SecretFormDraft,
      choice,
    );
    form = settled.draft;
    editBase = settled.base;
  }

  function settlePolicyConflict(field: string, choice: "keep" | "take"): void {
    const settled = settleConflict(
      { draft: currentPolicy(), base: policyBase },
      savedPolicy,
      field as keyof PolicyDraft,
      choice,
    );
    applyPolicyDraft(settled.draft);
    policyBase = settled.base;
  }

  function isExpired(secret: Secret): boolean {
    return !!secret.expiresAt && Date.parse(secret.expiresAt) <= Date.now();
  }

  async function load(): Promise<void> {
    try {
      const listAll = async (): Promise<Secret[]> => {
        const all: Secret[] = [];
        let cursor: string | undefined;
        do {
          const listed = await trellis
            .enrollmentSecretsList({
              deploymentId: codecs.ulid.decode(deploymentId),
              page: { limit: 200, ...(cursor ? { cursor } : {}) },
            })
            .orThrow();
          all.push(...listed.items);
          cursor = listed.page.nextCursor;
        } while (cursor);
        return all;
      };
      const [listed, read] = await Promise.all([
        listAll(),
        trellis
          .instancePolicyGet({ deploymentId: codecs.ulid.decode(deploymentId) })
          .orThrow(),
      ]);
      secrets = listed;
      policy = read;
      let revocationNotice: string | null = null;
      if (editingId !== null) {
        const activeSecret = listed.find(
          (item) => item.secretId === editingId && !item.revokedAt,
        );
        if (!activeSecret) {
          editingId = null;
          revocationNotice = `${editingTitle || "That secret"} was revoked or removed.`;
        } else {
          const merged = rebaseDraft(
            { draft: form, base: editBase },
            secretDraftOf(activeSecret),
          );
          form = merged.draft;
          editBase = merged.base;
          editingTitle = activeSecret.title;
        }
      }
      const nextPolicy = policyDraftOf(read);
      savedRetirementSeconds = nextPolicy.seconds;
      savedPolicy = nextPolicy.draft;
      if (!policyLoaded) {
        applyPolicyDraft(nextPolicy.draft);
        policyBase = nextPolicy.draft;
        policyLoaded = true;
      } else {
        const merged = rebaseDraft(
          { draft: currentPolicy(), base: policyBase },
          nextPolicy.draft,
        );
        applyPolicyDraft(merged.draft);
        policyBase = merged.base;
      }
      error = revocationNotice;
    } catch (cause) {
      error = projectConsoleError(cause).message;
    }
  }

  let loadedForDeploymentId = "";
  $effect(() => {
    const id = deploymentId;
    if (id !== loadedForDeploymentId) {
      loadedForDeploymentId = id;
      editingId = null;
      editingTitle = "";
      policyLoaded = false;
    }
    void load();
  });

  function startIssue(): void {
    editingId = null;
    editingTitle = "";
    shown = null;
    form = {
      title: serviceTitle,
      maxInstances: policy?.installation.secretMaxInstances ?? 20,
      perHour: policy?.installation.secretEnrollmentsPerHour ?? 100,
      expires: "",
      currentBuildOnly: false,
    };
    issuing = true;
  }

  function startEdit(secret: Secret): void {
    issuing = false;
    shown = null;
    const next = secretDraftOf(secret);
    form = { ...next };
    editBase = { ...next };
    editingTitle = secret.title;
    editingId = secret.secretId;
  }

  function expiry(): string | undefined {
    return localDateToExpiry(form.expires);
  }

  async function run(change: () => Promise<void>, unknown: string) {
    if (busy) return;
    busy = true;
    error = null;
    try {
      await change();
      await load();
      onchange();
    } catch (cause) {
      const refused = classifyMutationError(cause).kind !== "unknown";
      const message = refused ? projectConsoleError(cause).message : unknown;
      // A refusal means the secret changed since it was read; show it as it
      // is now, and keep saying why.
      if (refused) await load();
      error = message;
    } finally {
      busy = false;
    }
  }

  function issue(): Promise<void> {
    return run(async () => {
      const issued = await trellis
        .enrollmentSecretsIssue(
          apis.auth.API.actions["rpc:EnrollmentSecrets.Issue"].input.decode({
            deploymentId,
            title: form.title.trim(),
            maxInstances: form.maxInstances,
            enrollmentsPerHour: form.perHour,
            currentBuildOnly: form.currentBuildOnly,
            ...(expiry() ? { expiresAt: expiry() } : {}),
            idempotencyKey: newId("idempotencyKey"),
          }),
        )
        .orThrow();
      issuing = false;
      shown = issued.text ?? null;
    }, "It's unknown whether the secret was issued. Check the list; a secret that was issued can't be shown again.");
  }

  function save(secret: Secret): Promise<void> {
    if (editConflicts.length > 0) return Promise.resolve();
    return run(async () => {
      // The date field shows only the day, so an untouched field keeps the
      // exact expiry instead of moving it to that day's end.
      const edited = expiry();
      const expires =
        form.expires === formatLocalDateInput(secret.expiresAt)
          ? secret.expiresAt
          : edited && codecs.timestamp.decode(edited);
      await trellis
        .enrollmentSecretsUpdate({
          secretId: secret.secretId,
          title: form.title.trim(),
          maxInstances: form.maxInstances,
          enrollmentsPerHour: form.perHour,
          currentBuildOnly: form.currentBuildOnly,
          ...(expires ? { expiresAt: expires } : {}),
          expectedRevision: secret.revision,
          idempotencyKey: newId("idempotencyKey"),
        })
        .orThrow();
      editingId = null;
      editingTitle = "";
    }, "It's unknown whether the change was saved. Reload to check.");
  }

  async function confirmRevoke(
    secret: Secret,
    retireInstances: boolean,
  ): Promise<void> {
    if (busy) return;
    const intentDeployment = deploymentId;
    const targetSecretId = secret.secretId;
    const targetRevision = secret.revision;
    const confirmed = await confirmationModal?.confirm({
      title: retireInstances
        ? `Revoke ${secret.title} and retire its instances?`
        : `Revoke ${secret.title}?`,
      message: retireInstances
        ? `It creates no more instances, and its ${secret.instances} ${secret.instances === 1n ? "instance is" : "instances are"} retired and disconnected.`
        : "It creates no more instances. Existing instances keep running.",
      confirmLabel: retireInstances ? "Revoke and retire" : "Revoke secret",
    });
    if (!confirmed || deploymentId !== intentDeployment) return;
    await run(async () => {
      await trellis
        .enrollmentSecretsRevoke({
          secretId: targetSecretId,
          ...(retireInstances ? { retireInstances: true } : {}),
          expectedRevision: targetRevision,
          idempotencyKey: newId("idempotencyKey"),
        })
        .orThrow();
    }, "It's unknown whether the secret was revoked. Reload to check.");
  }

  function saveRetirement(): Promise<void> {
    if (policyConflicts.length > 0) return Promise.resolve();
    return run(async () => {
      const own = {
        ...(retirement === "off" ? { retireOffline: false } : {}),
        ...(retirement === "after"
          ? {
              retireOffline: true,
              retireOfflineAfterSeconds: secondsFromRetirementHours(
                retirementHours,
                savedRetirementSeconds,
              ),
            }
          : {}),
        ...(provisioned === "default"
          ? {}
          : { retireProvisioned: provisioned === "on" }),
      };
      await trellis
        .instancePolicySet(
          apis.auth.API.actions["rpc:InstancePolicy.Set"].input.decode({
            deploymentId,
            ...(Object.keys(own).length ? { deployment: own } : {}),
            idempotencyKey: newId("idempotencyKey"),
          }),
        )
        .orThrow();
      policyLoaded = false;
    }, "It's unknown whether the change was saved. Reload to check.");
  }
</script>

{#snippet limitsForm(
  submitLabel: string,
  submit: () => Promise<void>,
  blocked = false,
)}
  <form
    class="space-y-3 px-5 pb-4"
    aria-label={submitLabel}
    onsubmit={(event) => {
      event.preventDefault();
      void submit();
    }}
  >
    <label class="block"
      ><span class="trellis-field-label">Title</span><input
        class="input input-sm w-full"
        bind:value={form.title}
        required
      /></label
    >
    <div class="grid gap-3 sm:grid-cols-3">
      <label class="block"
        ><span class="trellis-field-label">Instances at once</span><input
          class="input input-sm w-full"
          type="number"
          min="1"
          bind:value={form.maxInstances}
        /></label
      >
      <label class="block"
        ><span class="trellis-field-label">New instances an hour</span><input
          class="input input-sm w-full"
          type="number"
          min="1"
          bind:value={form.perHour}
        /></label
      >
      <label class="block"
        ><span class="trellis-field-label">Stops working on</span><input
          class="input input-sm w-full"
          type="date"
          bind:value={form.expires}
        /></label
      >
    </div>
    <label class="flex items-start gap-2 text-sm"
      ><input
        type="checkbox"
        class="checkbox checkbox-sm mt-0.5"
        bind:checked={form.currentBuildOnly}
      /><span
        >Only the installed build<span
          class="block text-xs text-base-content/60"
          >Its instances can't install a new build themselves. Turn this on when
          you install each build before rolling it out.</span
        ></span
      ></label
    >
    {#if editing && editConflicts.length > 0}
      {@const saved = secretDraftOf(editing)}
      <DraftConflicts
        conflicts={editConflicts.map((field) => ({
          field,
          label: SECRET_LABELS[field],
          mine: describeSecretField(field, form),
          saved: describeSecretField(field, saved),
        }))}
        disabled={busy}
        onsettle={settleEditConflict}
      />
    {/if}
    <div class="flex gap-2">
      <button
        class="btn btn-primary btn-sm"
        type="submit"
        disabled={busy || blocked || !form.title.trim()}>{submitLabel}</button
      >
      <button
        class="btn btn-ghost btn-sm"
        type="button"
        onclick={() => {
          issuing = false;
          editingId = null;
          editingTitle = "";
        }}>Cancel</button
      >
    </div>
  </form>
{/snippet}

<section class="trellis-section" aria-labelledby="enrollment-title">
  <div class="flex items-center justify-between gap-3 px-5 py-4">
    <h2 id="enrollment-title" class="text-base font-semibold">Enrollment</h2>
    {#if canIssue && enabled}<button
        class="btn btn-outline btn-sm"
        type="button"
        disabled={busy}
        onclick={startIssue}
        ><Icon name="plus" size={16} />Issue a secret</button
      >{/if}
  </div>
  {#if error}<Notice variant="error" class="mx-5 mb-3">{error}</Notice>{/if}
  {#each alerted as secret (secret.secretId)}
    <Notice variant="warning" class="mx-5 mb-3" role="status"
      ><strong>{secret.title}</strong>: {secret.alerts
        .map((alert) => ALERTS[alert.kind])
        .join(" ")}</Notice
    >
  {/each}
  {#if issuing}{@render limitsForm("Issue secret", issue)}{/if}
  {#if shown}
    <div class="mx-5 mb-4 space-y-2 rounded-lg border border-base-300 p-4">
      <p class="text-sm font-medium">
        Copy the secret now. You won't see it again.
      </p>
      <p class="flex items-center gap-1">
        <code class="trellis-identifier break-all" data-enrollment-secret
          >{shown}</code
        ><CopyButton value={shown} label="Copy secret" />
      </p>
      <p class="flex items-center gap-1 text-xs text-base-content/70">
        <code class="break-all">TRELLIS_ENROLLMENT_SECRET={shown}</code
        ><CopyButton
          value={`TRELLIS_ENROLLMENT_SECRET=${shown}`}
          label="Copy environment line"
        />
      </p>
      <button
        class="btn btn-ghost btn-sm"
        type="button"
        onclick={() => (shown = null)}>Done</button
      >
    </div>
  {/if}
  {#if secrets.length}
    <DataTable class="border-t border-base-300">
      <thead>
        <tr>
          <th class="trellis-primary">Secret</th>
          <th><span class="max-sm:sr-only">State</span></th>
          <th class="hidden sm:table-cell">Instances</th>
          <th class="hidden sm:table-cell">Last used</th>
          <th><span class="sr-only">Actions</span></th>
        </tr>
      </thead>
      <tbody>
        {#each secrets as secret (secret.secretId)}
          <tr data-secret-id={secret.secretId}>
            <td class="trellis-primary">
              <span class="block font-medium">{secret.title}</span>
              <span class="block text-xs text-base-content/60"
                >Up to {secret.maxInstances} at once, {secret.enrollmentsPerHour}
                an hour{secret.currentBuildOnly
                  ? ", installed build only"
                  : ""}{secret.expiresAt
                  ? `, until ${formatDate(secret.expiresAt)}`
                  : ""}</span
              >
            </td>
            <td
              ><StatusBadge
                compact
                label={secret.revokedAt
                  ? "Revoked"
                  : isExpired(secret)
                    ? "Expired"
                    : "Active"}
                status={secret.revokedAt || isExpired(secret)
                  ? "offline"
                  : "healthy"}
              /></td
            >
            <td class="hidden sm:table-cell">
              <div class="w-28 space-y-1">
                <span class="block text-xs tabular-nums"
                  >{secret.instances} of {secret.maxInstances}</span
                >
                <progress
                  class={[
                    "progress h-1.5 w-full",
                    secret.instances >= secret.maxInstances
                      ? "progress-warning"
                      : "progress-primary",
                  ]}
                  value={Number(secret.instances)}
                  max={Math.max(1, Number(secret.maxInstances))}
                ></progress>
              </div>
            </td>
            <td class="hidden whitespace-nowrap sm:table-cell"
              >{secret.lastUsedAt ? formatDate(secret.lastUsedAt) : "Never"}</td
            >
            <td class="text-right">
              {#if !secret.revokedAt}
                <ActionMenu
                  widthClass="w-40"
                  ariaLabel={`Actions for ${secret.title}`}
                >
                  <li>
                    <button
                      disabled={busy ||
                        !canPerform(
                          authority.authority,
                          "enrollmentSecretsUpdate",
                        )}
                      onclick={() => startEdit(secret)}>Edit</button
                    >
                  </li>
                  <li>
                    <button
                      class="text-error"
                      disabled={busy ||
                        !canPerform(
                          authority.authority,
                          "enrollmentSecretsRevoke",
                        )}
                      onclick={() => void confirmRevoke(secret, false)}
                      >Revoke</button
                    >
                  </li>
                  {#if secret.instances > 0n}
                    <li>
                      <button
                        class="text-error"
                        disabled={busy ||
                          !canPerform(
                            authority.authority,
                            "enrollmentSecretsRevoke",
                          )}
                        onclick={() => void confirmRevoke(secret, true)}
                        >Revoke and retire instances</button
                      >
                    </li>
                  {/if}
                </ActionMenu>
              {/if}
            </td>
          </tr>
          {#if editing?.secretId === secret.secretId}
            <tr
              ><td colspan="5"
                >{@render limitsForm(
                  "Save",
                  () => save(secret),
                  editConflicts.length > 0,
                )}</td
              ></tr
            >
          {/if}
        {/each}
      </tbody>
    </DataTable>
  {:else if !issuing && !shown}
    <p class="px-5 pb-4 text-sm text-base-content/60">
      {live.length === 0 && canIssue
        ? "Issue a secret to let processes add themselves as instances."
        : "No enrollment secrets."}
    </p>
  {/if}
  {#if policy && canPerform(authority.authority, "instancePolicySet")}
    <form
      class="space-y-4 border-t border-base-300 px-5 py-4"
      aria-label="Retirement"
      onsubmit={(event) => {
        event.preventDefault();
        void saveRetirement();
      }}
    >
      <div class="flex flex-wrap items-end gap-3">
        <label class="block"
          ><span class="trellis-field-label">Retire offline instances</span
          ><select class="select select-sm" bind:value={retirement}
            ><option value="default"
              >Like other services ({policy.installation.retireOffline
                ? `after ${formatRetirementDuration(policy.installation.retireOfflineAfterSeconds)}`
                : "never"})</option
            ><option value="after">After a set time</option><option value="off"
              >Never</option
            ></select
          ></label
        >
        {#if retirement === "after"}<label class="block"
            ><span class="trellis-field-label">Hours offline</span><input
              class="input input-sm w-24"
              type="number"
              min={minRetirementHours}
              step="any"
              bind:value={retirementHours}
            /></label
          >{/if}
        <label class="block"
          ><span class="trellis-field-label">Added by hand too</span><select
            class="select select-sm"
            bind:value={provisioned}
            ><option value="default"
              >Like other services ({policy.installation.retireProvisioned
                ? "yes"
                : "no"})</option
            ><option value="on">Yes</option><option value="off">No</option
            ></select
          ></label
        >
        <button
          class="btn btn-outline btn-sm"
          type="submit"
          disabled={busy || policyConflicts.length > 0}>Save</button
        >
      </div>
      {#if policyConflicts.length > 0}
        <DraftConflicts
          conflicts={policyConflicts.map((field) => ({
            field,
            label: POLICY_LABELS[field],
            mine: describePolicyField(field, currentPolicy()),
            saved: describePolicyField(field, savedPolicy),
          }))}
          disabled={busy}
          onsettle={settlePolicyConflict}
        />
      {/if}
    </form>
  {/if}
</section>
<ConfirmationModal bind:this={confirmationModal} />
