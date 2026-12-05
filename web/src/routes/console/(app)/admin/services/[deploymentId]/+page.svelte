<script lang="ts">
  import { isErr } from "@oatscenter/result";
  import { formatDate, humanizeName } from "$lib/format";
  import { goto } from "$app/navigation";
  import { page } from "$app/state";
  import { apis } from "$lib/trellis-apis";
  import { onMount, tick } from "svelte";
  import { getTrellis } from "$lib/trellis";
  import { resolve } from "$lib/console_paths";
  import { getConsoleAuthority } from "$lib/console/authority.svelte.ts";
  import { canPerform } from "$lib/console/operations.ts";
  import { RequestScope } from "$lib/console/request_scope.ts";
  import { traverseAll } from "$lib/console/paging.ts";
  import { classifyMutationError } from "$lib/console/mutation.ts";
  import { projectConsoleError } from "$lib/console/display_value.ts";
  import { instanceIdentities } from "$lib/console/instance_identity.ts";
  import {
    beginOwnedWatch,
    LiveSubscription,
    RefreshScheduler,
    type WatchAttempt,
  } from "$lib/console/live_refresh.ts";
  import {
    instanceStatus,
    type InstanceState,
  } from "$lib/console/instance_status.ts";
  import ActionMenu from "$lib/components/ActionMenu.svelte";
  import ConfirmationModal from "$lib/components/ConfirmationModal.svelte";
  import CopyButton from "$lib/components/CopyButton.svelte";
  import DataTable from "$lib/components/DataTable.svelte";
  import HealthStatus from "$lib/components/HealthStatus.svelte";
  import InstallPublishedBuild from "$lib/components/InstallPublishedBuild.svelte";
  import Icon from "$lib/components/Icon.svelte";
  import LoadingState from "$lib/components/LoadingState.svelte";
  import Notice from "$lib/components/Notice.svelte";
  import PageToolbar from "$lib/components/PageToolbar.svelte";
  import Panel from "$lib/components/Panel.svelte";
  import StatusBadge from "$lib/components/StatusBadge.svelte";
  import ServiceUpdates from "$lib/components/ServiceUpdates.svelte";
  import ServiceUpdateHistory from "$lib/components/ServiceUpdateHistory.svelte";
  import ParticipantSettings from "$lib/components/ParticipantSettings.svelte";
  import WebhookEndpoints from "$lib/components/WebhookEndpoints.svelte";
  import EnrollmentSecrets from "$lib/components/EnrollmentSecrets.svelte";
  import { newId } from "@oatscenter/trellis";

  type Deployment = apis.auth.DeploymentsGetOutput["deployment"];
  type Instance = apis.auth.ServiceInstancesListOutput["items"][number];
  type Claim = apis.auth.ServiceClaimsListOutput["items"][number];
  type Update = apis.auth.ServiceUpdatesGetOutput["update"];
  type Health = apis.health.InspectOutput;
  type Running = Health["instances"][number];
  type ServiceTab =
    | "overview"
    | "instances"
    | "settings"
    | "enrollment"
    | "webhooks"
    | "updates";
  const trellis = getTrellis();
  const authority = getConsoleAuthority();
  const scope = new RequestScope("service-deployment");
  const deploymentId = $derived(page.params.deploymentId ?? "");
  const canInstallBuild = $derived(
    canPerform(authority.authority, "packagesPull") &&
      canPerform(authority.authority, "deploymentsApply"),
  );
  const canSeeEnrollment = $derived(
    canPerform(authority.authority, "enrollmentSecretsList"),
  );
  const canSeeSettings = $derived(canPerform(authority.authority, "configGet"));
  const canSeeWebhooks = $derived(
    canPerform(authority.authority, "webhooksEndpointsList"),
  );
  const canSeeUpdates = $derived(
    canPerform(authority.authority, "serviceUpdatesList"),
  );
  const activeTab = $derived.by<ServiceTab>(() => {
    const raw =
      page.url.searchParams.get("tab") ||
      page.url.hash.replace(/^#/, "").toLowerCase();
    if (raw === "overview") return "overview";
    if (raw === "instances") return "instances";
    if (raw === "settings" && canSeeSettings) return "settings";
    if (raw === "enrollment" && canSeeEnrollment) return "enrollment";
    if (raw === "webhooks" && canSeeWebhooks) return "webhooks";
    if (raw === "updates" && canSeeUpdates) return "updates";
    if (page.url.searchParams.has("review") && canSeeUpdates) return "updates";
    if (page.url.searchParams.has("instance") && canSeeSettings)
      return "settings";
    return "overview";
  });
  function selectTab(nextTab: ServiceTab): void {
    const url = new URL(page.url);
    url.hash = "";
    if (nextTab === "overview") {
      url.searchParams.delete("tab");
      url.searchParams.delete("review");
      url.searchParams.delete("instance");
    } else {
      url.searchParams.set("tab", nextTab);
    }
    void goto(url.pathname + url.search, {
      replaceState: true,
      noScroll: true,
      keepFocus: true,
    });
  }
  let deployment = $state.raw<Deployment | null>(null);
  // A service added without its IDL, until the service connects and is approved.
  let claim = $state.raw<Claim | null>(null);
  let instances = $state.raw<Instance[]>([]);
  // What each instance last reported, when health is visible; optional.
  let health = $state.raw<Health | null>(null);
  let updates = $state.raw<Update[]>([]);
  let capabilityTitles = $state.raw<Map<string, string>>(new Map());
  let loading = $state(true);
  let error = $state<string | null>(null);
  let instanceError = $state<string | null>(null);
  let busy = $state(false);
  let uncertain = $state(false);
  let adding = $state(false);
  let showRemoved = $state(false);
  let title = $state("");
  let identityPublicKey = $state("");
  let receipt = $state.raw<apis.auth.ServiceInstancesProvisionOutput | null>(
    null,
  );
  let settingsInstance = $state("");
  let settingsAvailable = $state(false);
  let confirmationModal: ConfirmationModal | undefined = $state();

  const identities = $derived(
    instanceIdentities(
      instances,
      new Map(
        deployment
          ? [[deployment.deploymentId, humanizeName(deployment.title)]]
          : [],
      ),
    ),
  );
  const instanceNames = $derived(
    new Map([...identities].map(([id, identity]) => [id, identity.name])),
  );
  const running = $derived(
    new Map<string, Running>(
      (health?.instances ?? [])
        .filter((item) => item.deploymentId === deployment?.deploymentId)
        .map((item) => [item.instanceId, item]),
    ),
  );
  // Removed and retired instances are kept for a while, collapsed below.
  const ended = (instance: Instance) =>
    instance.state === "removed" || instance.state === "retired";
  const current = $derived(instances.filter((instance) => !ended(instance)));
  const removed = $derived(instances.filter(ended));
  const RETIRED_REASONS: Record<
    NonNullable<Instance["retiredReason"]>,
    string
  > = {
    offline: "Retired after staying offline",
    stopped: "Retired itself when it stopped",
    replaced: "Replaced by a newer instance",
    secretRevoked: "Retired with its enrollment secret",
  };
  const listed = $derived(showRemoved ? instances : current);
  const turnedOn = $derived(
    current.filter((instance) => instance.state === "active").length,
  );
  // What each instance is doing now: Auth's view of its connection joined
  // with its latest heartbeat.
  const statuses = $derived(
    new Map(
      instances.map((instance) => [
        instance.instanceId,
        instanceStatus(
          instance,
          running.get(instance.instanceId),
          deployment?.implementationDigest,
        ),
      ]),
    ),
  );
  const connected = $derived(
    current.filter(
      (instance) => statuses.get(instance.instanceId)?.state !== "offline",
    ).length,
  );
  // The deployment names its installed build. An administrator can apply a
  // build directly, which leaves no update behind, so the history only dates
  // the build when one of its applied updates installed exactly that build.
  const installedDigest = $derived(deployment?.implementationDigest);
  const installed = $derived(
    updates.find(
      (update) =>
        update.state === "applied" &&
        update.participantDigest === installedDigest,
    ),
  );
  // The installed build, by the version an instance running it reports.
  const installedText = $derived.by(() => {
    const version = [...running.values()].find(
      (item) => item.contractDigest === installedDigest,
    )?.latestSample.participant.version;
    const build = buildLabel(installedDigest, version);
    return installed?.decidedAt
      ? `${build} installed ${formatDate(installed.decidedAt)}`
      : build;
  });

  $effect(() => {
    const id = deploymentId;
    if (scope.setKey(id)) {
      deployment = null;
      claim = null;
      receipt = null;
      health = null;
      updates = [];
      adding = false;
      uncertain = false;
      settingsInstance = "";
    }
    void load(id);
  });
  async function load(id: string): Promise<void> {
    // Only the service the route names is read; a reread asked for by a
    // change made on another one is dropped.
    if (id !== scope.key) return;
    const token = scope.begin();
    loading = true;
    error = null;
    try {
      const input = apis.auth.API.actions["rpc:Deployments.Get"].input.decode({
        deploymentId: id,
      });
      const result = await trellis.deploymentsGet(input).orThrow();
      if (!scope.isCurrent(token)) return;
      if (result.deployment.kind !== "service")
        throw new Error("This exact deployment is not a service deployment.");
      deployment = result.deployment;
      const [listed, reported] = await Promise.all([
        traverseAll(async (page) => {
          const response = await trellis
            .serviceInstancesList({
              deploymentId: result.deployment.deploymentId,
              page,
            })
            .orThrow();
          return { items: response.items, cursor: response.page.nextCursor };
        }),
        loadHealth(result.deployment),
      ]);
      if (!scope.isCurrent(token)) return;
      instances = [...listed.items];
      health = reported;
      instanceError = listed.complete
        ? null
        : projectConsoleError(listed.error).message;
    } catch (cause) {
      if (!scope.isCurrent(token)) return;
      let found: Claim | undefined;
      try {
        found = await findClaim(id);
      } catch (lookup) {
        if (scope.isCurrent(token)) error = projectConsoleError(lookup).message;
        return;
      }
      if (!scope.isCurrent(token)) return;
      if (found?.state === "claimed" && found.deploymentId) {
        await goto(
          resolve("/admin/services/[deploymentId]", {
            deploymentId: found.deploymentId,
          }),
          { replaceState: true },
        );
        return;
      }
      if (found?.state === "waiting") claim = found;
      else error = projectConsoleError(cause).message;
    } finally {
      if (scope.settle(token)) loading = false;
    }
  }
  // Instances, their heartbeats and the installed build change while an
  // upgrade runs; subscribe to healthWatch when visible and permitted, and
  // coalesce refreshes via RefreshScheduler.
  $effect(() => {
    const key = deployment?.deploymentId;
    if (!key || !canPerform(authority.authority, "healthWatch")) return;
    let active = true;
    let watchAttempt: WatchAttempt<unknown> | null = null;
    const scheduler = new RefreshScheduler({
      delayMs: 1_000,
      canRefresh: () => document.visibilityState === "visible",
      onRefresh: () => refreshInstances(key),
    });
    const live = new LiveSubscription({
      subscribe: async () => {
        if (document.visibilityState !== "visible") return;
        const attempt = beginOwnedWatch({
          open: (signal) => trellis.healthWatch({}, { signal }).orThrow(),
          onFrame: () => scheduler.notify(),
          stillOwned: (): boolean => active && watchAttempt === attempt,
          onUnexpectedEnd: (cause) => {
            if (document.visibilityState === "visible") {
              live.closed(cause);
            }
          },
        });
        watchAttempt = attempt;
        await attempt.ready;
      },
      unsubscribe: async () => {
        const attempt = watchAttempt;
        watchAttempt = null;
        attempt?.controller.abort();
        attempt?.stream?.close?.();
      },
    });
    const onVisibilityChange = () => {
      if (document.visibilityState === "visible") {
        void live.start();
        scheduler.notify();
      } else {
        void live.pause();
      }
    };
    document.addEventListener("visibilitychange", onVisibilityChange);
    if (document.visibilityState === "visible") {
      void live.start();
    }
    return () => {
      active = false;
      document.removeEventListener("visibilitychange", onVisibilityChange);
      scheduler.dispose();
      const attempt = watchAttempt;
      watchAttempt = null;
      attempt?.controller.abort();
      attempt?.stream?.close?.();
      void live.dispose();
    };
  });
  let refreshing = false;
  async function refreshInstances(key: string): Promise<void> {
    if (refreshing || scope.disposed) return;
    refreshing = true;
    try {
      const { deployment: target } = await trellis
        .deploymentsGet(
          apis.auth.API.actions["rpc:Deployments.Get"].input.decode({
            deploymentId: key,
          }),
        )
        .orThrow();
      const [listed, reported] = await Promise.all([
        traverseAll(async (page) => {
          const response = await trellis
            .serviceInstancesList({ deploymentId: target.deploymentId, page })
            .orThrow();
          return { items: response.items, cursor: response.page.nextCursor };
        }),
        loadHealth(target),
      ]);
      // A build installed while this poll ran left a newer revision here than
      // the one it read; the next poll reads that one.
      if (
        deployment?.deploymentId !== key ||
        target.revision < deployment.revision ||
        !listed.complete
      )
        return;
      deployment = target;
      instances = [...listed.items];
      health = reported;
    } catch {
      // A missed refresh keeps what the page shows; the next one tries again.
    } finally {
      refreshing = false;
    }
  }

  const STATE_LABELS: Record<InstanceState, string> = {
    offline: "Not connected",
    starting: "Starting",
    waitingForApproval: "Waiting for approval",
    waitingForSettings: "Waiting for settings",
    serving: "Serving",
    stopping: "Stopping",
  };
  function stateTone(state: InstanceState): "healthy" | "degraded" | "offline" {
    return state === "serving"
      ? "healthy"
      : state === "offline"
        ? "offline"
        : "degraded";
  }

  // Health is context for the instances; the page stands without it.
  async function loadHealth(target: Deployment): Promise<Health | null> {
    try {
      const result = await trellis
        .healthInspect({
          participantKind: "service",
          contractId: target.participantId,
          historyLimit: 1n,
        })
        .take();
      return isErr(result) ? null : result;
    } catch {
      return null;
    }
  }
  async function findClaim(id: string): Promise<Claim | undefined> {
    const listed = await traverseAll(async (page) => {
      const response = await trellis.serviceClaimsList({ page }).orThrow();
      return { items: response.items, cursor: response.page.nextCursor };
    });
    const found = listed.items.find((item) => item.claimId === id);
    if (!found && !listed.complete) throw listed.error;
    return found;
  }
  async function removeClaim(): Promise<void> {
    if (
      !claim ||
      busy ||
      !canPerform(authority.authority, "serviceClaimsRemove")
    )
      return;
    const target = claim;
    const confirmed = await confirmationModal?.confirm({
      title: "Remove this service?",
      message:
        "Its identity stops working, and anything it asked for is turned down.",
      confirmLabel: "Remove",
      targetLabel: "Service",
      targetName: humanizeName(target.title),
    });
    if (!confirmed || scope.disposed || claim?.claimId !== target.claimId)
      return;
    // The outcome belongs to this service's page: once the route names
    // another service, it is dropped.
    const route = scope.key;
    const onRoute = () => !scope.disposed && scope.key === route;
    busy = true;
    try {
      await trellis
        .serviceClaimsRemove({
          claimId: target.claimId,
          expectedRevision: target.revision,
          idempotencyKey: newId("idempotencyKey"),
        })
        .orThrow();
      if (onRoute()) await goto(resolve("/admin/services"));
    } catch (cause) {
      if (!onRoute()) return;
      const message = projectConsoleError(cause).message;
      // A refusal means the service changed since it was read, such as one
      // that has since connected; show it as it is now.
      if (classifyMutationError(cause).kind !== "unknown")
        await load(target.claimId);
      if (onRoute()) error = message;
    } finally {
      busy = false;
    }
  }
  async function provision(): Promise<void> {
    if (
      !deployment ||
      busy ||
      uncertain ||
      loading ||
      deployment.state !== "enabled" ||
      !canPerform(authority.authority, "serviceInstancesProvision")
    )
      return;
    const target = deployment;
    const route = scope.key;
    busy = true;
    error = null;
    try {
      const input = apis.auth.API.actions[
        "rpc:ServiceInstances.Provision"
      ].input.decode({
        deploymentId: target.deploymentId,
        title: title.trim(),
        idempotencyKey: newId("idempotencyKey"),
        ...(identityPublicKey.trim()
          ? { identityPublicKey: identityPublicKey.trim() }
          : {}),
      });
      const result = await trellis.serviceInstancesProvision(input).orThrow();
      if (scope.disposed || scope.key !== route) return;
      receipt = result;
      title = "";
      identityPublicKey = "";
      adding = false;
      await load(target.deploymentId);
    } catch (cause) {
      if (scope.disposed || scope.key !== route) return;
      uncertain = classifyMutationError(cause).kind === "unknown";
      const message = uncertain
        ? "Provisioning outcome unknown. Inspect service instances; a one-time secret cannot be recovered."
        : projectConsoleError(cause).message;
      // A refusal means the service changed since it was read, such as one
      // turned off; show it as it is now. The typed name and key stay.
      if (!uncertain) await load(target.deploymentId);
      if (!scope.disposed && scope.key === route) error = message;
    } finally {
      busy = false;
    }
  }

  type InstanceChange = "enable" | "disable" | "remove";
  type ServiceChange = "enable" | "disable" | "remove";
  const INSTANCE_OPERATIONS = {
    enable: "serviceInstancesEnable",
    disable: "serviceInstancesDisable",
    remove: "serviceInstancesRemove",
  } as const;
  const SERVICE_OPERATIONS = {
    enable: "deploymentsEnable",
    disable: "deploymentsDisable",
    remove: "deploymentsRemove",
  } as const;

  // Runs one change against the exact record it was asked for, then reloads.
  async function mutate(run: () => Promise<unknown>): Promise<void> {
    if (!deployment) return;
    const target = deployment;
    const route = scope.key;
    busy = true;
    error = null;
    try {
      await run();
      if (!scope.disposed && scope.key === route)
        await load(target.deploymentId);
    } catch (cause) {
      if (scope.disposed || scope.key !== route) return;
      uncertain = classifyMutationError(cause).kind === "unknown";
      const message = uncertain
        ? "We couldn't confirm the change. Refresh before trying again."
        : projectConsoleError(cause).message;
      // A refusal means the service or instance changed since it was read;
      // show it as it is now, and keep saying why.
      if (!uncertain) await load(target.deploymentId);
      if (!scope.disposed && scope.key === route) error = message;
    } finally {
      busy = false;
    }
  }

  async function changeInstance(
    instance: Instance,
    change: InstanceChange,
  ): Promise<void> {
    if (
      !deployment ||
      busy ||
      uncertain ||
      loading ||
      !canPerform(authority.authority, INSTANCE_OPERATIONS[change])
    )
      return;
    const name = identities.get(instance.instanceId)?.name ?? "";
    if (change !== "enable") {
      const confirmed = await confirmationModal?.confirm(
        change === "disable"
          ? {
              title: "Turn off this instance?",
              message:
                "It is disconnected and can't connect again until it is turned back on.",
              confirmLabel: "Turn off",
              targetLabel: "Instance",
              targetName: name,
            }
          : {
              title: "Remove this instance?",
              message:
                "Its identity stops working for good. The service and its other instances keep running.",
              confirmLabel: "Remove instance",
              targetLabel: "Instance",
              targetName: name,
              expectedValue: name,
            },
      );
      if (!confirmed || scope.disposed) return;
    }
    const input = {
      instanceId: instance.instanceId,
      expectedRevision: instance.revision,
      idempotencyKey: newId("idempotencyKey"),
    };
    await mutate(() =>
      change === "enable"
        ? trellis.serviceInstancesEnable(input).orThrow()
        : change === "disable"
          ? trellis.serviceInstancesDisable(input).orThrow()
          : trellis.serviceInstancesRemove(input).orThrow(),
    );
  }

  async function changeService(change: ServiceChange): Promise<void> {
    if (
      !deployment ||
      busy ||
      uncertain ||
      loading ||
      !canPerform(authority.authority, SERVICE_OPERATIONS[change])
    )
      return;
    const target = deployment;
    const name = humanizeName(target.title);
    if (change !== "enable") {
      const confirmed = await confirmationModal?.confirm(
        change === "disable"
          ? {
              title: "Disable this service?",
              message:
                "Every instance is disconnected and can't connect until the service is enabled again.",
              confirmLabel: "Disable service",
              targetLabel: "Service",
              targetName: name,
              expectedValue: name,
            }
          : {
              title: "Remove this service?",
              message:
                "Its instances stop working for good and it leaves the services list. Its stored data is kept.",
              confirmLabel: "Remove service",
              targetLabel: "Service",
              targetName: name,
              expectedValue: name,
            },
      );
      if (
        !confirmed ||
        scope.disposed ||
        deployment?.revision !== target.revision
      )
        return;
    }
    const input = {
      deploymentId: target.deploymentId,
      expectedRevision: target.revision,
      idempotencyKey: newId("idempotencyKey"),
    };
    await mutate(async () => {
      if (change === "enable") await trellis.deploymentsEnable(input).orThrow();
      else if (change === "disable")
        await trellis.deploymentsDisable(input).orThrow();
      else {
        await trellis.deploymentsRemove(input).orThrow();
        await goto(resolve("/admin/services"));
      }
    });
  }

  async function openSettings(instance: Instance): Promise<void> {
    settingsInstance = instance.instanceId;
    selectTab("settings");
    await tick();
  }

  function ago(iso: string): string {
    const seconds = Math.floor((Date.now() - new Date(iso).getTime()) / 1000);
    if (!Number.isFinite(seconds)) return "—";
    if (seconds < 5) return "just now";
    if (seconds < 60) return `${seconds} s ago`;
    const minutes = Math.floor(seconds / 60);
    if (minutes < 60) return `${minutes} min ago`;
    const hours = Math.floor(minutes / 60);
    return hours < 24 ? `${hours} h ago` : `${Math.floor(hours / 24)} d ago`;
  }

  // A build as people know it: its reported version, or a short digest.
  function buildLabel(digest: string | undefined, version?: string): string {
    if (version) return version;
    return digest ? `Build ${digest.slice(0, 8)}` : "—";
  }

  onMount(() => () => scope.dispose());
</script>

{#snippet summary()}
  {#if deployment}
    <p
      class="mt-2 flex flex-wrap items-center gap-x-2 gap-y-1 text-sm text-base-content/75"
    >
      {#if health}<HealthStatus
          status={health.participant.effectiveStatus}
        /><span aria-hidden="true" class="text-base-content/40">·</span>{/if}
      <span class="tabular-nums"
        >{turnedOn} of {current.length}
        {current.length === 1 ? "instance" : "instances"} on</span
      >
      {#if health}<span aria-hidden="true" class="text-base-content/40">·</span
        ><span class="tabular-nums">{connected} connected</span>{/if}
      <span aria-hidden="true" class="text-base-content/40">·</span>
      <span>{installedText}</span>
    </p>
    <details class="mt-2 text-sm">
      <summary
        class="w-fit cursor-pointer text-base-content/65 hover:text-base-content"
        >Technical details</summary
      >
      <dl
        class="mt-2 grid max-w-3xl gap-x-4 gap-y-1 text-xs sm:grid-cols-[7rem_minmax(0,1fr)]"
      >
        <dt class="text-base-content/60">Service ID</dt>
        <dd class="flex items-center gap-1">
          <span class="trellis-identifier break-all"
            >{deployment.deploymentId}</span
          ><CopyButton
            value={deployment.deploymentId}
            label="Copy service ID"
          />
        </dd>
        <dt class="text-base-content/60">Contract</dt>
        <dd class="trellis-identifier break-all">{deployment.participantId}</dd>
        <dt class="text-base-content/60">Build digest</dt>
        <dd class="trellis-identifier break-all">
          {deployment.implementationDigest}
        </dd>
        <dt class="text-base-content/60">Revision</dt>
        <dd class="tabular-nums">{deployment.revision}</dd>
      </dl>
    </details>
  {/if}
{/snippet}

{#snippet meta()}
  {#if deployment}<StatusBadge
      label={deployment.state === "enabled" ? "Active" : "Disabled"}
      status={deployment.state === "enabled" ? "healthy" : "offline"}
    />{/if}
{/snippet}

<section class="max-w-5xl space-y-5">
  <PageToolbar
    eyebrow="Services"
    title={deployment
      ? humanizeName(deployment.title)
      : claim
        ? humanizeName(claim.title)
        : "Service"}
    description={deployment
      ? humanizeName(deployment.participantId)
      : undefined}
    {meta}
    {summary}
    >{#snippet actions()}<button
        class="btn btn-ghost btn-sm"
        disabled={loading}
        onclick={() => void load(deploymentId)}
        ><Icon name="refresh" size={16} />Refresh</button
      >{#if deployment}<ActionMenu
          widthClass="w-48"
          ariaLabel="Service actions"
          buttonBaseClass="btn btn-ghost btn-sm btn-square"
        >
          {#if deployment.state === "enabled"}
            <li>
              <button
                disabled={busy ||
                  uncertain ||
                  !canPerform(authority.authority, "deploymentsDisable")}
                onclick={() => void changeService("disable")}
                >Disable service</button
              >
            </li>
          {:else if deployment.state === "disabled"}
            <li>
              <button
                disabled={busy ||
                  uncertain ||
                  !canPerform(authority.authority, "deploymentsEnable")}
                onclick={() => void changeService("enable")}
                >Enable service</button
              >
            </li>
          {/if}
          <li>
            <button
              class="text-error"
              disabled={busy ||
                uncertain ||
                !canPerform(authority.authority, "deploymentsRemove")}
              onclick={() => void changeService("remove")}
              >Remove service</button
            >
          </li>
        </ActionMenu>{/if}{/snippet}</PageToolbar
  >
  {#if error}<Notice variant={uncertain ? "warning" : "error"}>{error}</Notice
    >{/if}
  {#if claim}
    <div class="trellis-section flex flex-wrap items-center gap-3 p-5">
      <span class="badge badge-neutral">Waiting for its service</span>
      <span class="text-sm text-base-content/65"
        >When it connects, approve what it asks for to add it.</span
      >
      {#if canPerform(authority.authority, "serviceClaimsRemove")}<button
          class="btn btn-outline btn-error btn-sm ml-auto"
          disabled={busy}
          onclick={() => void removeClaim()}>Remove</button
        >{/if}
    </div>
    {#if canPerform(authority.authority, "serviceUpdatesList")}<ServiceUpdates
        deploymentId={claim.claimId}
        focus={page.url.searchParams.get("update") ?? undefined}
        onapplied={() => void load(deploymentId)}
      />{/if}
    {#if canPerform(authority.authority, "configGet")}<ParticipantSettings
        claimId={claim.claimId}
      />{/if}
  {/if}
  {#if deployment && canPerform(authority.authority, "serviceUpdatesList")}<ServiceUpdates
      deploymentId={deployment.deploymentId}
      focus={page.url.searchParams.get("update") ?? undefined}
      onapplied={() => void load(deploymentId)}
      bind:updates
      bind:titles={capabilityTitles}
    />{/if}
  {#if loading && !deployment}<LoadingState
      label="Loading service"
    />{:else if deployment}
    <div
      role="tablist"
      aria-label="Service sections"
      class="tabs tabs-border border-b border-base-300"
    >
      <button
        type="button"
        role="tab"
        class={["tab gap-2", activeTab === "overview" && "tab-active"]}
        aria-selected={activeTab === "overview"}
        onclick={() => selectTab("overview")}>Overview</button
      >
      <button
        type="button"
        role="tab"
        class={["tab gap-2", activeTab === "instances" && "tab-active"]}
        aria-selected={activeTab === "instances"}
        onclick={() => selectTab("instances")}
      >
        <span>Instances</span>
        <span class="badge badge-sm badge-ghost tabular-nums"
          >{current.length}</span
        >
      </button>
      {#if canSeeSettings}
        <button
          type="button"
          role="tab"
          class={["tab gap-2", activeTab === "settings" && "tab-active"]}
          aria-selected={activeTab === "settings"}
          onclick={() => selectTab("settings")}>Settings</button
        >
      {/if}
      {#if canSeeEnrollment}
        <button
          type="button"
          role="tab"
          class={["tab gap-2", activeTab === "enrollment" && "tab-active"]}
          aria-selected={activeTab === "enrollment"}
          onclick={() => selectTab("enrollment")}>Enrollment</button
        >
      {/if}
      {#if canSeeWebhooks}
        <button
          type="button"
          role="tab"
          class={["tab gap-2", activeTab === "webhooks" && "tab-active"]}
          aria-selected={activeTab === "webhooks"}
          onclick={() => selectTab("webhooks")}>Webhooks</button
        >
      {/if}
      {#if canSeeUpdates}
        <button
          type="button"
          role="tab"
          class={["tab gap-2", activeTab === "updates" && "tab-active"]}
          aria-selected={activeTab === "updates"}
          onclick={() => selectTab("updates")}
        >
          <span>Updates</span>
          {#if updates.length > 0}
            <span class="badge badge-sm badge-ghost tabular-nums"
              >{updates.length}</span
            >
          {/if}
        </button>
      {/if}
    </div>

    {#if activeTab === "overview"}
      {@const connectedPct =
        current.length > 0 ? Math.round((connected / current.length) * 100) : 0}
      <div class="grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
        <div class="trellis-section p-4">
          <p class="trellis-eyebrow">Instances online</p>
          <p class="mt-1 text-2xl font-semibold tabular-nums">
            {connected}<span class="text-sm font-normal text-base-content/55">
              / {current.length}</span
            >
          </p>
          <progress
            class={[
              "progress mt-2 h-1.5 w-full",
              connected === current.length && current.length > 0
                ? "progress-success"
                : connected > 0
                  ? "progress-warning"
                  : "progress-neutral",
            ]}
            value={connectedPct}
            max="100"
          ></progress>
          <p class="mt-1 text-xs text-base-content/60">
            {turnedOn} enabled · {current.length - turnedOn} off
          </p>
        </div>

        <div class="trellis-section p-4">
          <p class="trellis-eyebrow">Health</p>
          <div class="mt-2">
            {#if health}
              <HealthStatus status={health.participant.effectiveStatus} />
            {:else}
              <StatusBadge label="No health data" status="offline" />
            {/if}
          </div>
          <p class="mt-2 text-xs text-base-content/60">
            {deployment.state === "enabled"
              ? "Service accepting traffic"
              : "Service disabled"}
          </p>
        </div>

        <div class="trellis-section p-4">
          <p
            class="trellis-eyebrow"
            title="The immutable package version and contract digest currently installed for this service."
          >
            Installed package
          </p>
          <p
            class="mt-1 truncate text-base font-semibold"
            title={installedDigest}
          >
            {buildLabel(
              installedDigest,
              [...running.values()].find(
                (item) => item.contractDigest === installedDigest,
              )?.latestSample.participant.version,
            )}
          </p>
          <p class="mt-1 text-xs text-base-content/60">
            {#if installed?.decidedAt}
              Installed {formatDate(installed.decidedAt)}
            {:else}
              Revision {deployment.revision}
            {/if}
          </p>
        </div>

        <div class="trellis-section p-4">
          <p class="trellis-eyebrow">Quick actions</p>
          <div class="mt-2 flex flex-wrap gap-1.5">
            <button
              type="button"
              class="btn btn-outline btn-xs"
              onclick={() => selectTab("instances")}>Instances</button
            >
            {#if canSeeSettings}
              <button
                type="button"
                class="btn btn-outline btn-xs"
                onclick={() => selectTab("settings")}>Settings</button
              >
            {/if}
            {#if canSeeEnrollment}
              <button
                type="button"
                class="btn btn-outline btn-xs"
                onclick={() => selectTab("enrollment")}>Enrollment</button
              >
            {/if}
            {#if canSeeWebhooks}
              <button
                type="button"
                class="btn btn-outline btn-xs"
                onclick={() => selectTab("webhooks")}>Webhooks</button
              >
            {/if}
          </div>
        </div>
      </div>

      {#if canInstallBuild}<InstallPublishedBuild
          {deployment}
          onapplied={(applied) => {
            deployment = applied;
          }}
          onrefused={() => void load(deploymentId)}
        />{/if}
    {/if}

    {#if activeTab === "instances"}
      <section class="trellis-section" aria-labelledby="instances-title">
        <div
          class="flex flex-wrap items-center justify-between gap-3 px-5 pt-5 pb-3"
        >
          <h2 id="instances-title" class="text-base font-semibold">
            Instances
          </h2>
          {#if deployment.state === "enabled" && canPerform(authority.authority, "serviceInstancesProvision")}<button
              class="btn btn-outline btn-sm"
              aria-expanded={adding}
              onclick={() => {
                adding = !adding;
                receipt = null;
              }}><Icon name="plus" size={16} />Add an instance</button
            >{/if}
        </div>
        {#if instanceError}<Notice variant="warning" class="mx-5 mb-3"
            >Some instances couldn't be loaded: {instanceError}</Notice
          >{/if}
        {#if adding}
          <form
            class="trellis-form border-t border-base-300 bg-base-200/40 px-5 py-4"
            aria-label="Add an instance"
            onsubmit={(event) => {
              event.preventDefault();
              void provision();
            }}
          >
            <label class="trellis-field"
              ><span class="trellis-field-label">Instance title</span><input
                class="input w-full"
                bind:value={title}
                required
              /></label
            >
            <details class="text-sm">
              <summary class="cursor-pointer text-base-content/70"
                >Use the instance's own key</summary
              >
              <label class="trellis-field mt-2"
                ><span class="trellis-field-label">Public key</span><input
                  class="input w-full font-mono"
                  bind:value={identityPublicKey}
                /><span class="trellis-field-help"
                  >Leave empty to get a one-time setup key instead.</span
                ></label
              >
            </details>
            <div class="trellis-action-row">
              <button
                class="btn btn-ghost"
                type="button"
                onclick={() => (adding = false)}>Cancel</button
              >
              <button
                class="btn btn-primary"
                type="submit"
                disabled={busy || uncertain || !title.trim()}>Provision</button
              >
            </div>
          </form>
        {/if}
        {#if receipt}
          <div class="border-t border-base-300 bg-base-200/40 px-5 py-4">
            <Panel title="Provisioning receipt"
              ><p class="text-sm">
                Added {receipt.instance.principal.title || "a new instance"}.
              </p>
              {#if receipt.provisioningSecret}<p
                  class="trellis-field-help mt-2"
                >
                  Give this one-time setup key to the new instance. You won't
                  see it again.
                </p>
                <code
                  class="mt-2 block break-all rounded-field bg-base-200 p-3 select-all"
                  >{receipt.provisioningSecret}</code
                >{:else}<p class="trellis-field-help mt-2">
                  It will connect with its own key; no setup key is needed.
                </p>{/if}</Panel
            >
          </div>
        {/if}
        <DataTable class="border-t border-base-300">
          <thead>
            <tr>
              <th class="trellis-primary">Instance</th>
              <th><span class="max-sm:sr-only">State</span></th>
              <th class="hidden sm:table-cell">Running</th>
              <th
                class="hidden sm:table-cell"
                title="Installed package version or short digest">Version</th
              >
              <th class="hidden sm:table-cell">Added</th>
              <th><span class="sr-only">Actions</span></th>
            </tr>
          </thead>
          <tbody>
            {#each listed as instance (instance.instanceId)}
              {@const identity = identities.get(instance.instanceId)}
              {@const report = running.get(instance.instanceId)}
              {@const status = statuses.get(instance.instanceId)}
              {@const build = buildLabel(
                status?.build.digest,
                status?.build.version,
              )}
              <tr
                data-instance-id={instance.instanceId}
                class={ended(instance) ? "text-base-content/55" : undefined}
              >
                <td class="trellis-primary">
                  <span class="block font-medium">{identity?.name}</span>
                  <span
                    class="flex flex-wrap gap-x-3 text-xs text-base-content/60"
                  >
                    <span class="max-sm:hidden"
                      ><span class="trellis-identifier"
                        >{instance.instanceId}</span
                      ></span
                    >
                    {#if identity?.key}<span
                        >Key <span class="trellis-identifier"
                          >{identity.key}</span
                        ></span
                      >{/if}
                  </span>
                  <span class="block text-xs text-base-content/60 sm:hidden"
                    >{status ? STATE_LABELS[status.state] : "Not connected"} · {build}</span
                  >
                  {#if instance.origin.kind === "enrolled"}<span
                      class="block text-xs text-base-content/60"
                      >Enrolled with {instance.origin.secretTitle ??
                        "an enrollment secret"}</span
                    >{/if}
                  {#if instance.state === "retired" && instance.retiredReason}<span
                      class="block text-xs text-base-content/60"
                      data-retired-reason={instance.retiredReason}
                      >{RETIRED_REASONS[
                        instance.retiredReason
                      ]}{#if instance.lastSeenAt}
                        · last seen {formatDate(instance.lastSeenAt)}{/if}</span
                    >{/if}
                  {#if status && status.state !== "offline" && !status.build.current && status.build.digest}<span
                      class="mt-0.5 flex items-center gap-1 text-xs text-warning"
                      ><Icon name="alert" size={12} />Runs an older build</span
                    >{:else if instance.state === "disabled" && !instance.upToDate}<span
                      class="mt-0.5 flex items-center gap-1 text-xs text-base-content/60"
                      >Holds an older build; it can't be turned on</span
                    >{/if}
                </td>
                <td>
                  <StatusBadge
                    compact
                    label={instance.state === "active"
                      ? "On"
                      : instance.state === "removed"
                        ? "Removed"
                        : instance.state === "retired"
                          ? "Retired"
                          : "Off"}
                    status={instance.state === "active" ? "healthy" : "offline"}
                  />
                </td>
                <td
                  class="hidden sm:table-cell"
                  data-runtime-state={status?.state}
                  data-health-status={status?.health?.status}
                >
                  {#if status}
                    <span class="flex flex-col gap-0.5">
                      <StatusBadge
                        dot
                        label={STATE_LABELS[status.state]}
                        status={stateTone(status.state)}
                      />
                      <!-- Running and healthy, or offline, says it all; otherwise name what fails. -->
                      {#if status.health && status.health.status !== "healthy" && status.health.status !== "offline"}
                        <span class="text-xs"
                          ><HealthStatus status={status.health.status} /></span
                        >
                        {#each status.health.failingChecks as check (check.name)}<span
                            class="text-xs text-error"
                            data-failing-check={check.name}
                            >{humanizeName(
                              check.name,
                            )}{#if check.error ?? check.summary}: {check.error ??
                                check.summary}{/if}</span
                          >{/each}
                      {:else if status.health?.status === "offline" && status.state !== "offline"}
                        <span
                          class="flex items-center gap-1 text-xs text-warning"
                          data-heartbeats-stopped
                          ><Icon name="alert" size={12} />Heartbeats stopped</span
                        >
                      {/if}
                      {#if status.state === "waitingForApproval"}
                        {#if status.reviewUrl}<a
                            class="link text-xs"
                            href={status.reviewUrl}>Review the update</a
                          >{:else}<span class="text-xs text-base-content/60"
                            >Its update waits for approval</span
                          >{/if}
                      {:else if status.state === "waitingForSettings"}
                        <span class="text-xs text-base-content/60"
                          >Needs {status.missingSettings.join(", ")}</span
                        >
                      {/if}
                      {#if status.connectedAt && status.state !== "offline"}<span
                          class="text-xs text-base-content/60"
                          >Connected {ago(status.connectedAt)}</span
                        >{/if}
                      {#if status.lastHeartbeat}<span
                          class="text-xs text-base-content/60"
                          title={formatDate(status.lastHeartbeat)}
                          >Last heartbeat {ago(status.lastHeartbeat)}</span
                        >{:else if !report}<span
                          class="text-xs text-base-content/55"
                          >Never reported</span
                        >{/if}
                    </span>
                  {/if}
                </td>
                <td class="hidden sm:table-cell">
                  <span class="flex flex-col items-start gap-0.5">
                    <span
                      class={status?.build.version
                        ? undefined
                        : "trellis-identifier"}
                      title={status?.build.digest}>{build}</span
                    >
                    {#if status?.build.digest}<StatusBadge
                        label={status.build.current ? "Current" : "Older"}
                        status={status.build.current ? "healthy" : "degraded"}
                      />{/if}
                  </span>
                </td>
                <td class="hidden whitespace-nowrap sm:table-cell"
                  >{formatDate(instance.principal.createdAt)}</td
                >
                <td class="text-right">
                  {#if !ended(instance)}
                    <ActionMenu
                      widthClass="w-48"
                      ariaLabel={`Actions for ${identity?.name ?? instance.instanceId}`}
                    >
                      {#if instance.state === "active"}
                        <li>
                          <button
                            disabled={busy ||
                              uncertain ||
                              !canPerform(
                                authority.authority,
                                "serviceInstancesDisable",
                              )}
                            onclick={() =>
                              void changeInstance(instance, "disable")}
                            >Turn off</button
                          >
                        </li>
                      {:else}
                        <li>
                          <button
                            disabled={busy ||
                              uncertain ||
                              deployment.state !== "enabled" ||
                              !instance.upToDate ||
                              !canPerform(
                                authority.authority,
                                "serviceInstancesEnable",
                              )}
                            title={!instance.upToDate
                              ? "It holds an older build than the service's installed one."
                              : deployment.state !== "enabled"
                                ? "Enable the service first."
                                : undefined}
                            onclick={() =>
                              void changeInstance(instance, "enable")}
                            >Turn on</button
                          >
                        </li>
                      {/if}
                      {#if canSeeSettings}
                        <li>
                          <button onclick={() => void openSettings(instance)}
                            >Settings</button
                          >
                        </li>
                      {/if}
                      <li>
                        <button
                          class="text-error"
                          disabled={busy ||
                            uncertain ||
                            !canPerform(
                              authority.authority,
                              "serviceInstancesRemove",
                            )}
                          onclick={() =>
                            void changeInstance(instance, "remove")}
                          >Remove</button
                        >
                      </li>
                    </ActionMenu>
                  {/if}
                </td>
              </tr>
            {:else}
              <tr
                ><td colspan="6" class="text-base-content/60"
                  >No instances yet. Add one, or let a service connect with a
                  key you provisioned.</td
                ></tr
              >
            {/each}
          </tbody>
        </DataTable>
        {#if removed.length}
          <div class="border-t border-base-300 px-5 py-3">
            <button
              type="button"
              class="btn btn-ghost btn-sm"
              onclick={() => (showRemoved = !showRemoved)}
              >{showRemoved
                ? "Hide retired and removed instances"
                : `Show ${removed.length} retired or removed`}</button
            >
          </div>
        {/if}
      </section>
    {/if}

    {#if activeTab === "enrollment" && canSeeEnrollment}<EnrollmentSecrets
        deploymentId={deployment.deploymentId}
        serviceTitle={humanizeName(deployment.title)}
        enabled={deployment.state === "enabled"}
        onchange={() => {
          if (deployment) void refreshInstances(deployment.deploymentId);
        }}
      />{/if}

    {#if activeTab === "settings" && canSeeSettings}<ParticipantSettings
        deploymentId={deployment.deploymentId}
        {instanceNames}
        bind:instanceId={settingsInstance}
        bind:available={settingsAvailable}
      />{/if}

    {#if activeTab === "webhooks" && canSeeWebhooks}<WebhookEndpoints
        deploymentId={deployment.deploymentId}
      />{/if}

    {#if activeTab === "updates" && canSeeUpdates}<ServiceUpdateHistory
        {updates}
        titles={capabilityTitles}
      />{/if}
  {/if}
</section>
<ConfirmationModal bind:this={confirmationModal} />
