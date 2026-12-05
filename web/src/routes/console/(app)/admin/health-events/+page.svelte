<script lang="ts">
  import { isErr } from "@oatscenter/result";
  import { type apis } from "$lib/trellis-apis";
  import { onDestroy, untrack } from "svelte";
  import DataTable from "$lib/components/DataTable.svelte";
  import EmptyState from "$lib/components/EmptyState.svelte";
  import HealthStatus from "$lib/components/HealthStatus.svelte";
  import Icon from "$lib/components/Icon.svelte";
  import Pager from "$lib/components/Pager.svelte";
  import LoadingState from "$lib/components/LoadingState.svelte";
  import Notice from "$lib/components/Notice.svelte";
  import PageToolbar from "$lib/components/PageToolbar.svelte";
  import StatusBadge from "$lib/components/StatusBadge.svelte";
  import {
    boundedNumber,
    errorMessage,
    formatDate,
    humanizeName,
  } from "$lib/format";
  import { getTrellis } from "$lib/trellis";
  import { nextCursorPage, previousCursorPage } from "$lib/cursor_history.ts";
  import { TABLE_PAGE_LIMIT } from "$lib/console/paging.ts";
  import {
    classifyScope,
    inferWorkspaceLabel,
    matchesScopeFilter,
    type ScopeFilter,
  } from "$lib/console/scope.ts";
  import {
    beginOwnedWatch,
    LiveSubscription,
    RefreshScheduler,
    type WatchAttempt,
  } from "$lib/console/live_refresh.ts";

  type Participant = apis.health.QueryOutput["items"][number];

  const trellis = getTrellis();
  const RPC_TIMEOUT_MS = 10_000;

  let snapshot = $state.raw<apis.health.QueryOutput | null>(null);
  let summary = $state.raw<apis.health.SummaryOutput | null>(null);
  let inspection = $state.raw<apis.health.InspectOutput | null>(null);
  let healthMetrics = $state.raw<apis.health.MetricsOutput | null>(null);
  let storage = $state.raw<apis.health.StorageOutput | null>(null);
  let loading = $state(true);
  let detailLoading = $state(false);
  let error = $state<string | null>(null);
  let watchError = $state<string | null>(null);
  let metricsError = $state<string | null>(null);
  let detailSequence = 0;
  let loadSequence = 0;
  let disposed = false;
  let watchAttempt: WatchAttempt<unknown> | null = null;
  let subscription: LiveSubscription | null = null;
  const refreshScheduler = new RefreshScheduler({
    delayMs: 250,
    canRefresh: () => !disposed && document.visibilityState === "visible",
    onRefresh: refresh,
    onRefreshError: (cause) => {
      watchError = errorMessage(cause);
    },
  });
  let selectedKey = $state<string | null>(null);
  let selectedInstanceId = $state<string | null>(null);
  let cursor = $state<string | undefined>();
  let cursorBackStack = $state<string[]>([]);
  let nextCursor = $state<string | undefined>();

  const HEALTH_STATUSES = [
    "healthy",
    "degraded",
    "unhealthy",
    "offline",
  ] as const;
  let globalCounts = $state.raw<Record<string, number> | null>(null);

  function instanceHealthRank(status: string): number {
    switch (status) {
      case "unhealthy":
        return 0;
      case "degraded":
        return 1;
      case "offline":
        return 2;
      case "healthy":
        return 3;
      default:
        return 4;
    }
  }

  const participants = $derived(snapshot?.items ?? []);
  const selectedParticipant = $derived(
    participants.find(
      (participant) => participantKey(participant) === selectedKey,
    ) ??
      participants[0] ??
      null,
  );
  const instances = $derived(inspection?.instances ?? []);
  const sortedInstances = $derived(
    [...instances].sort(
      (left, right) =>
        instanceHealthRank(left.effectiveStatus) -
          instanceHealthRank(right.effectiveStatus) ||
        left.instanceId.localeCompare(right.instanceId),
    ),
  );
  const selectedInstance = $derived(
    sortedInstances.find(
      (instance) => instance.instanceId === selectedInstanceId,
    ) ??
      sortedInstances[0] ??
      null,
  );
  let statusFilter = $state<"all" | "attention">("all");
  let scopeFilter = $state<ScopeFilter>("all");
  const workspaceLabel = $derived(
    inferWorkspaceLabel(
      participants.map((p) => p.contractId || p.participantName),
      "Workspace",
    ),
  );
  const singlePage = $derived(cursorBackStack.length === 0 && !nextCursor);
  const statusCounts = $derived(
    HEALTH_STATUSES.map((status) => ({
      status,
      count:
        globalCounts !== null
          ? (globalCounts[status] ?? 0)
          : singlePage
            ? participants.filter(
                (participant) => participant.effectiveStatus === status,
              ).length
            : null,
    })),
  );
  const visibleParticipants = $derived(
    participants.filter((participant) => {
      if (
        statusFilter === "attention" &&
        participant.effectiveStatus === "healthy"
      ) {
        return false;
      }
      const pScope = classifyScope(
        participant.participantName,
        participant.contractId,
      );
      return matchesScopeFilter(pScope, scopeFilter);
    }),
  );

  function participantKey(participant: Participant): string {
    return `${participant.participantKind}:${participant.contractId}`;
  }

  function formatKind(kind: string): string {
    return kind === "device" ? "Device" : "Service";
  }

  function onlineSummary(participant: {
    onlineInstances: bigint;
    offlineInstances: bigint;
  }): string {
    const online = Number(participant.onlineInstances);
    return `${online} of ${online + Number(participant.offlineInstances)} running`;
  }

  function formatRelativeTime(value: string, reference = Date.now()): string {
    const seconds = Math.max(
      0,
      Math.floor((reference - Date.parse(value)) / 1000),
    );
    if (seconds < 60) return `${seconds}s ago`;
    const minutes = Math.floor(seconds / 60);
    if (minutes < 60) return `${minutes}m ago`;
    const hours = Math.floor(minutes / 60);
    if (hours < 24) return `${hours}h ago`;
    return `${Math.floor(hours / 24)}d ago`;
  }

  const STORAGE_LABELS: Record<string, string> = {
    eventStream: "Event stream",
    recordedEvents: "Event history",
    deadLetters: "Failed deliveries",
    deadLetterJournal: "Failed delivery log",
    replayStream: "Delivery retries",
    eventsDatabase: "Events database",
    jobHistory: "Job history",
    jobWork: "Job queue",
    jobAdvisories: "Job delivery notices",
    jobsDatabase: "Jobs database",
    healthStream: "Health reports",
    healthDatabase: "Health database",
    authDatabase: "Sign-in and access database",
  };

  function formatBytes(value: bigint): string {
    const bytes = boundedNumber(value);
    if (bytes < 1024) return `${bytes} B`;
    if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
    if (bytes < 1024 * 1024 * 1024)
      return `${(bytes / (1024 * 1024)).toFixed(1)} MB`;
    return `${(bytes / (1024 * 1024 * 1024)).toFixed(1)} GB`;
  }

  type JetStream = NonNullable<apis.health.StorageOutput["jetstream"]>;
  type Usage = JetStream["storage"];

  function describeUsage(usage: Usage): string {
    const limit =
      usage.limit === undefined ? "no limit" : `of ${formatBytes(usage.limit)}`;
    return `${formatBytes(usage.used)} used, ${formatBytes(usage.reserved)} reserved ${limit}`;
  }

  /** The broker's storage and memory, the server's when Trellis can see it. */
  function usageRows(jetstream: JetStream): { label: string; text: string }[] {
    const rows = [{ label: "Storage", text: describeUsage(jetstream.storage) }];
    if (jetstream.serverStorage)
      rows.push({
        label: "Server storage",
        text: describeUsage(jetstream.serverStorage),
      });
    rows.push({ label: "Memory", text: describeUsage(jetstream.memory) });
    if (jetstream.serverMemory)
      rows.push({
        label: "Server memory",
        text: describeUsage(jetstream.serverMemory),
      });
    return rows;
  }

  function formatAvailability(value: number | null | undefined): string {
    return value == null ? "Not enough data" : `${(value * 100).toFixed(2)}%`;
  }

  const CHANGE_REASONS: Record<string, string> = {
    "first-sample": "First report",
    "heartbeat-resumed": "Started reporting again",
    "heartbeat-change": "Reported a new status",
    "deadline-expired": "Stopped reporting",
  };

  function changeReason(reason: string): string {
    return CHANGE_REASONS[reason] ?? reason;
  }

  /** Readable key/value pairs from reported info; nested values are skipped. */
  function infoEntries(info: unknown): [string, string][] {
    if (!info || typeof info !== "object") return [];
    const entries: [string, string][] = [];
    for (const [key, value] of Object.entries(info)) {
      const items = Array.isArray(value) ? value : [value];
      if (
        items.length === 0 ||
        !items.every((item) =>
          ["string", "number", "boolean", "bigint"].includes(typeof item),
        )
      )
        continue;
      entries.push([humanizeName(key), items.map(String).join(", ")]);
    }
    return entries;
  }

  async function loadParticipants(): Promise<void> {
    const sequence = ++loadSequence;
    // Query is primary; Summary and Storage are independent panels.
    const [
      result,
      healthySummary,
      degradedSummary,
      unhealthySummary,
      offlineSummary,
      storageResult,
    ] = await Promise.allSettled([
      trellis
        .healthQuery(
          {
            page: {
              ...(cursor === undefined ? {} : { cursor }),
              limit: TABLE_PAGE_LIMIT,
            },
          },
          { timeout: RPC_TIMEOUT_MS },
        )
        .take(),
      trellis
        .healthSummary({ statuses: ["healthy"] }, { timeout: RPC_TIMEOUT_MS })
        .take(),
      trellis
        .healthSummary({ statuses: ["degraded"] }, { timeout: RPC_TIMEOUT_MS })
        .take(),
      trellis
        .healthSummary({ statuses: ["unhealthy"] }, { timeout: RPC_TIMEOUT_MS })
        .take(),
      trellis
        .healthSummary({ statuses: ["offline"] }, { timeout: RPC_TIMEOUT_MS })
        .take(),
      trellis.storage({}, { timeout: RPC_TIMEOUT_MS }).take(),
    ]);
    if (sequence !== loadSequence || disposed) return;
    if (result.status === "rejected") throw result.reason;
    if (isErr(result.value)) throw result.value;
    snapshot = result.value;
    nextCursor = result.value.page.nextCursor;
    if (!selectedKey && result.value.items[0]) {
      selectedKey = participantKey(result.value.items[0]);
    }
    const summaryEntries: Array<
      readonly [(typeof HEALTH_STATUSES)[number], typeof healthySummary]
    > = [
      ["healthy", healthySummary],
      ["degraded", degradedSummary],
      ["unhealthy", unhealthySummary],
      ["offline", offlineSummary],
    ];
    const fulfilledSummaries = summaryEntries.flatMap(([status, entry]) =>
      entry.status === "fulfilled" &&
      entry.value !== null &&
      !isErr(entry.value)
        ? [[status, entry.value] as const]
        : [],
    );
    summary = fulfilledSummaries[0]?.[1] ?? null;
    globalCounts =
      fulfilledSummaries.length === HEALTH_STATUSES.length
        ? Object.fromEntries(
            fulfilledSummaries.map(([status, value]) => [
              status,
              boundedNumber(value.count),
            ]),
          )
        : null;
    storage =
      storageResult.status === "fulfilled" &&
      storageResult.value !== null &&
      !isErr(storageResult.value)
        ? storageResult.value
        : null;
  }

  function goPrevious() {
    const previous = { cursor, back: cursorBackStack };
    ({ cursor, back: cursorBackStack } = previousCursorPage(previous));
    selectedKey = null;
    selectedInstanceId = null;
    void refresh().then(() => {
      // A failed page retains the last valid cursor and page data.
      if (error !== null) {
        cursor = previous.cursor;
        cursorBackStack = previous.back;
      }
    });
  }

  function goNext() {
    if (!nextCursor) return;
    const previous = { cursor, back: cursorBackStack };
    ({ cursor, back: cursorBackStack } = nextCursorPage(previous, nextCursor));
    selectedKey = null;
    selectedInstanceId = null;
    void refresh().then(() => {
      if (error !== null) {
        cursor = previous.cursor;
        cursorBackStack = previous.back;
      }
    });
  }

  // A live refresh updates the open detail in place; only a new selection
  // shows it loading.
  async function loadDetail(
    participant: Participant | null,
    inPlace = false,
  ): Promise<void> {
    const sequence = ++detailSequence;
    metricsError = null;
    if (!participant) {
      inspection = null;
      healthMetrics = null;
      return;
    }
    // Capture the exact identity before awaiting so a fast selection change
    // cannot show A's metrics under B's title.
    const participantKind = participant.participantKind;
    const contractId = participant.contractId;
    detailLoading = !inPlace;
    const end = new Date();
    const start = new Date(end.getTime() - 24 * 60 * 60 * 1000);
    const [inspectResult, metricsResult] = await Promise.allSettled([
      trellis
        .healthInspect(
          { participantKind, contractId, historyLimit: 100n },
          { timeout: RPC_TIMEOUT_MS },
        )
        .take(),
      trellis
        .healthMetrics(
          {
            participantKind,
            contractId,
            start: start.toISOString(),
            end: end.toISOString(),
            stepMs: 60n * 60n * 1000n,
          },
          { timeout: RPC_TIMEOUT_MS },
        )
        .take(),
    ]);
    if (sequence !== detailSequence || disposed) return;
    try {
      if (
        inspectResult.status === "fulfilled" &&
        inspectResult.value !== null &&
        !isErr(inspectResult.value)
      ) {
        inspection = inspectResult.value;
      } else {
        inspection = null;
        error =
          inspectResult.status === "rejected"
            ? errorMessage(inspectResult.reason)
            : inspectResult.value === null
              ? "Health inspection is not permitted."
              : errorMessage(inspectResult.value);
      }
      // A valid inspection is retained when only metrics fail.
      if (
        metricsResult.status === "fulfilled" &&
        metricsResult.value !== null &&
        !isErr(metricsResult.value)
      ) {
        healthMetrics = metricsResult.value;
      } else {
        healthMetrics = null;
        metricsError =
          metricsResult.status === "rejected"
            ? errorMessage(metricsResult.reason)
            : metricsResult.value === null
              ? "Health metrics are not permitted."
              : errorMessage(metricsResult.value);
      }
    } finally {
      if (sequence === detailSequence && !disposed) detailLoading = false;
    }
  }

  async function refresh(): Promise<void> {
    await loadParticipants();
    if (disposed) return;
    await loadDetail(selectedParticipant, true);
  }

  async function selectParticipant(participant: Participant): Promise<void> {
    selectedKey = participantKey(participant);
    selectedInstanceId = null;
    error = null;
    try {
      await loadDetail(participant);
    } catch (cause) {
      error = errorMessage(cause);
    }
  }

  function stopWatch() {
    const attempt = watchAttempt;
    watchAttempt = null;
    attempt?.controller.abort();
    attempt?.stream?.close?.();
    void subscription?.dispose();
    subscription = null;
  }

  function startWatch() {
    stopWatch();
    const live = new LiveSubscription({
      subscribe: async () => {
        const attempt = beginOwnedWatch({
          open: (signal) => trellis.healthWatch({}, { signal }).orThrow(),
          onFrame: () => refreshScheduler.notify(),
          stillOwned: (): boolean => !disposed && watchAttempt === attempt,
          onUnexpectedEnd: (cause) => live.closed(cause),
        });
        watchAttempt = attempt;
        await attempt.ready;
      },
      unsubscribe: async () => {
        const attempt = watchAttempt;
        watchAttempt = null;
        attempt?.controller.abort();
        attempt?.stream?.close?.();
        await attempt?.pump;
      },
      onStatus: (status, detail) => {
        if (disposed) return;
        watchError =
          status === "reconnecting"
            ? `Health watch disconnected; retry ${detail?.attempt ?? 1} in ${((detail?.retryInMs ?? 1_000) / 1_000).toFixed(0)}s. Manual refresh remains available.`
            : null;
      },
    });
    subscription = live;
    void live.start();
  }

  $effect(() => {
    untrack(() => {
      void refresh()
        .catch((cause) => {
          if (!disposed) error = errorMessage(cause);
        })
        .finally(() => {
          if (!disposed) loading = false;
        });
      startWatch();
    });
    return () => {
      ++loadSequence;
      ++detailSequence;
      stopWatch();
    };
  });

  function handleVisibilityChange(): void {
    if (document.visibilityState === "visible") refreshScheduler.resume();
  }

  onDestroy(() => {
    disposed = true;
    ++loadSequence;
    ++detailSequence;
    stopWatch();
    refreshScheduler.dispose();
  });
</script>

<svelte:document onvisibilitychange={handleVisibilityChange} />

<section class="space-y-5">
  <PageToolbar
    title="Health"
    description="Whether your services and devices are running well."
  >
    {#snippet actions()}
      {#if summary}
        <span class="text-xs text-base-content/50"
          >Updated {formatRelativeTime(summary.asOf)}</span
        >
      {/if}
    {/snippet}
  </PageToolbar>

  {#if error}<Notice variant="error">{error}</Notice>{/if}
  {#if watchError}<Notice variant="warning"
      >Live updates paused. {watchError}</Notice
    >{/if}
  {#if summary?.projection.gapDetected}
    <Notice variant="warning"
      >Some health history is missing, so recent changes may not show.</Notice
    >
  {/if}

  {#if loading}
    <LoadingState label="Loading health" />
  {:else}
    {@const totalStatusCount = statusCounts.reduce(
      (sum, item) => sum + (item.count ?? 0),
      0,
    )}
    <div class="grid grid-cols-2 gap-3 lg:grid-cols-4">
      {#each statusCounts as item (item.status)}
        <div class="rounded-box border border-base-300 bg-base-100 px-4 py-3">
          <div class="text-sm text-base-content/70">
            <HealthStatus status={item.status} />
          </div>
          <div class="mt-1 text-2xl font-semibold tabular-nums">
            {item.count ?? "—"}
          </div>
        </div>
      {/each}
    </div>
    {#if totalStatusCount > 0}
      <div
        class="flex h-2 w-full overflow-hidden rounded-full bg-base-200"
        role="img"
        aria-label="Overall health distribution"
      >
        {#each statusCounts as item (item.status)}
          {#if (item.count ?? 0) > 0}
            <div
              class={[
                "h-full",
                item.status === "healthy"
                  ? "bg-success"
                  : item.status === "degraded"
                    ? "bg-warning"
                    : item.status === "unhealthy"
                      ? "bg-error"
                      : "bg-base-content/35",
              ]}
              style={`width: ${((item.count ?? 0) / totalStatusCount) * 100}%`}
              title={`${item.status}: ${item.count}`}
            ></div>
          {/if}
        {/each}
      </div>
    {/if}

    <div class="grid gap-4 xl:grid-cols-[minmax(0,1fr)_28rem]">
      <div class="trellis-section min-w-0">
        <div class="flex flex-wrap items-center justify-between gap-3 p-4">
          <h2 class="text-base font-semibold">Services and devices</h2>
          <div class="flex flex-wrap items-center gap-2">
            <div class="trellis-segment" role="group" aria-label="Scope">
              {#each [["all", "All"], ["domain", workspaceLabel], ["system", "System"]] as const as [val, label] (val)}
                <button
                  type="button"
                  class={{ active: scopeFilter === val }}
                  aria-pressed={scopeFilter === val}
                  onclick={() => (scopeFilter = val)}>{label}</button
                >
              {/each}
            </div>
            <div class="trellis-segment" role="group" aria-label="Filter">
              <button
                type="button"
                class={{ active: statusFilter === "all" }}
                aria-pressed={statusFilter === "all"}
                onclick={() => (statusFilter = "all")}>All</button
              >
              <button
                type="button"
                class={{ active: statusFilter === "attention" }}
                aria-pressed={statusFilter === "attention"}
                onclick={() => (statusFilter = "attention")}
                >Needs attention</button
              >
            </div>
          </div>
        </div>
        {#if visibleParticipants.length === 0}
          <EmptyState
            class="m-4"
            title={participants.length
              ? "Everything is healthy"
              : "Nothing is reporting yet"}
            description={participants.length
              ? "No service or device needs attention."
              : "Services and devices show up after they first report in."}
          />
        {:else}
          <DataTable>
            <thead>
              <tr>
                <th class="trellis-primary">Name</th>
                <th><span class="max-sm:sr-only">Health</span></th>
                <th class="hidden sm:table-cell">Running</th>
                <th class="hidden sm:table-cell">Version</th>
                <th class="hidden sm:table-cell">Last seen</th>
              </tr>
            </thead>
            <tbody>
              {#each visibleParticipants as participant (participantKey(participant))}
                {@const active =
                  participantKey(participant) ===
                  participantKey(selectedParticipant ?? participant)}
                <tr class={active ? "bg-primary/10" : ""}>
                  <td class="trellis-primary">
                    <button
                      type="button"
                      class="flex items-center gap-3 text-left"
                      aria-pressed={active}
                      onclick={() => void selectParticipant(participant)}
                    >
                      <span
                        class="grid h-9 w-9 shrink-0 max-sm:hidden place-items-center rounded-full bg-base-200 text-base-content/70"
                        ><Icon
                          name={participant.participantKind === "device"
                            ? "laptop"
                            : "box"}
                          size={18}
                        /></span
                      >
                      <span class="min-w-0">
                        <span class="block font-medium hover:underline"
                          >{humanizeName(participant.participantName)}</span
                        >
                        <span class="block text-xs text-base-content/60"
                          >{formatKind(participant.participantKind)}<span
                            class="sm:hidden"
                            >{` · ${onlineSummary(participant)} · ${formatRelativeTime(participant.lastSeenAt)}`}</span
                          ></span
                        >
                      </span>
                    </button>
                  </td>
                  <td
                    ><HealthStatus
                      compact
                      status={participant.effectiveStatus}
                    /></td
                  >
                  <td class="hidden tabular-nums sm:table-cell"
                    >{onlineSummary(participant)}</td
                  >
                  <td class="hidden text-base-content/75 sm:table-cell"
                    >{participant.versions.join(", ") || "—"}</td
                  >
                  <td class="hidden text-base-content/75 sm:table-cell"
                    >{formatRelativeTime(participant.lastSeenAt)}</td
                  >
                </tr>
              {/each}
            </tbody>
          </DataTable>
          {#if cursorBackStack.length > 0 || nextCursor}
            <Pager
              summary={`Showing ${visibleParticipants.length} on this page`}
              canPrevious={cursorBackStack.length > 0}
              canNext={!!nextCursor}
              onPrevious={goPrevious}
              onNext={goNext}
            />
          {/if}
        {/if}
      </div>

      <div class="trellis-section min-w-0 p-5">
        {#if detailLoading}
          <LoadingState label="Loading details" />
        {:else if inspection && selectedParticipant}
          <div class="flex items-start justify-between gap-3">
            <div class="min-w-0">
              <h2 class="truncate text-lg font-semibold">
                {humanizeName(inspection.participant.participantName)}
              </h2>
              <p class="text-sm text-base-content/60">
                {formatKind(inspection.participant.participantKind)}
              </p>
            </div>
            <HealthStatus status={inspection.participant.effectiveStatus} />
          </div>

          <dl class="mt-4 grid grid-cols-2 gap-3">
            <div class="rounded-field bg-base-200/60 px-3 py-2">
              <dt class="text-xs text-base-content/60">Uptime, last 24h</dt>
              <dd class="text-lg font-semibold">
                {formatAvailability(healthMetrics?.summary.availability)}
              </dd>
            </div>
            <div class="rounded-field bg-base-200/60 px-3 py-2">
              <dt class="text-xs text-base-content/60">Running</dt>
              <dd class="text-lg font-semibold">
                {onlineSummary(inspection.participant)}
              </dd>
            </div>
          </dl>
          {#if metricsError}<p class="mt-2 text-xs text-base-content/60">
              Uptime isn't available: {metricsError}
            </p>{/if}

          {#if sortedInstances.length > 1 && selectedInstance}
            <label class="mt-4 block space-y-1.5">
              <span
                class="flex items-center justify-between gap-2 text-xs font-medium text-base-content/70"
              >
                <span>Instance ({sortedInstances.length})</span>
                <HealthStatus
                  compact
                  status={selectedInstance.effectiveStatus}
                />
              </span>
              <select
                class="select select-sm w-full"
                aria-label="Instance"
                value={selectedInstance.instanceId}
                onchange={(event) => {
                  selectedInstanceId = event.currentTarget.value;
                }}
              >
                {#each sortedInstances as instance (instance.instanceId)}
                  <option value={instance.instanceId}
                    >{instance.instanceId} ({instance.effectiveStatus}{instance
                      .latestSample.participant.version
                      ? ` · ${instance.latestSample.participant.version}`
                      : ""})</option
                  >
                {/each}
              </select>
            </label>
          {/if}

          {#if selectedInstance}
            <h3 class="mt-5 text-sm font-semibold">Checks</h3>
            {#if selectedInstance.latestSample.checks.length === 0}
              <p class="mt-1 text-sm text-base-content/60">
                This {formatKind(
                  inspection.participant.participantKind,
                ).toLowerCase()} doesn't report any checks.
              </p>
            {:else}
              <ul
                class="mt-2 divide-y divide-base-300 rounded-field border border-base-300"
              >
                {#each selectedInstance.latestSample.checks as check (check.name)}
                  <li
                    class="flex items-center justify-between gap-3 px-3 py-2 text-sm"
                  >
                    <span class="min-w-0">
                      <span class="block font-medium"
                        >{humanizeName(check.name)}</span
                      >
                      {#if check.summary}<span
                          class="block truncate text-xs text-base-content/60"
                          >{check.summary}</span
                        >{/if}
                      {#if check.error}<span class="block text-xs text-error"
                          >{check.error}</span
                        >{/if}
                      {#each infoEntries(check.info) as [label, value] (label)}<span
                          class="block text-xs text-base-content/60"
                          >{label}: {value}</span
                        >{/each}
                    </span>
                    <span class="flex items-center gap-3">
                      <span class="text-xs text-base-content/60 tabular-nums"
                        >{check.latencyMs.toFixed(0)} ms</span
                      >
                      <StatusBadge
                        label={check.status === "ok" ? "OK" : check.status}
                        status={check.status === "ok"
                          ? "healthy"
                          : check.status === "degraded"
                            ? "degraded"
                            : "unhealthy"}
                      />
                    </span>
                  </li>
                {/each}
              </ul>
            {/if}
          {/if}

          <h3 class="mt-5 text-sm font-semibold">Recent changes</h3>
          <ol class="mt-2 space-y-2">
            {#each inspection.history.slice(0, 8) as interval (interval.intervalId)}
              <li class="flex items-start gap-3 text-sm">
                <span class="w-36 shrink-0"
                  ><HealthStatus status={interval.effectiveStatus} /></span
                >
                <span class="min-w-0 text-base-content/70">
                  {formatRelativeTime(interval.startedAt)}{interval.endedAt
                    ? ""
                    : " · now"}
                  {#if interval.reason}<span class="block truncate text-xs"
                      >{changeReason(interval.reason)}</span
                    >{/if}
                </span>
              </li>
            {/each}
          </ol>

          {#if selectedInstance}
            {@const reported = selectedInstance.latestSample.participant}
            <h3 class="mt-5 text-sm font-semibold">About this instance</h3>
            <dl
              class="mt-2 grid grid-cols-[7rem_minmax(0,1fr)] gap-x-3 gap-y-1.5 text-sm"
            >
              {#if selectedInstance.latestSample.summary}
                <dt class="text-base-content/60">Status</dt>
                <dd>{selectedInstance.latestSample.summary}</dd>
              {/if}
              {#if reported.version}
                <dt class="text-base-content/60">Version</dt>
                <dd>{reported.version}</dd>
              {/if}
              <dt class="text-base-content/60">Runs on</dt>
              <dd>
                {humanizeName(reported.runtime)}{reported.runtimeVersion
                  ? ` ${reported.runtimeVersion}`
                  : ""}
              </dd>
              <dt class="text-base-content/60">Started</dt>
              <dd>{formatRelativeTime(reported.startedAt)}</dd>
              <dt class="text-base-content/60">Last report</dt>
              <dd>{formatRelativeTime(selectedInstance.observedAt)}</dd>
              <dt class="text-base-content/60">Next report by</dt>
              <dd>{formatDate(selectedInstance.heartbeatDeadline)}</dd>
              {#each infoEntries(reported.info) as [label, value] (label)}
                <dt class="truncate text-base-content/60">{label}</dt>
                <dd class="break-words">{value}</dd>
              {/each}
            </dl>
          {/if}
        {:else}
          <p class="py-10 text-center text-sm text-base-content/60">
            Choose a service or device to see its details.
          </p>
        {/if}
      </div>
    </div>

    {#if storage && (storage.classes.length > 0 || storage.jetstream)}
      <div class="trellis-section min-w-0" data-testid="storage">
        <div class="flex flex-wrap items-center justify-between gap-3 p-4">
          <h2 class="text-base font-semibold">Storage</h2>
          <span class="text-xs text-base-content/50"
            >Measured {formatRelativeTime(storage.asOf)}</span
          >
        </div>
        {#if storage.jetstream}
          {@const jetstream = storage.jetstream}
          <div class="space-y-3 px-4 pb-4" data-testid="jetstream">
            <dl class="grid gap-x-6 gap-y-2 text-sm sm:grid-cols-[auto_1fr]">
              <dt class="text-base-content/60">NATS</dt>
              <dd>
                <HealthStatus
                  status={jetstream.status === "ok" ? "healthy" : "degraded"}
                />
              </dd>
              {#each usageRows(jetstream) as row (row.label)}
                <dt class="text-base-content/60">{row.label}</dt>
                <dd class="tabular-nums">{row.text}</dd>
              {/each}
            </dl>
            {#each jetstream.problems as problem (problem)}
              <Notice variant="warning">{problem}</Notice>
            {/each}
          </div>
        {/if}
        <DataTable>
          <thead>
            <tr>
              <th class="trellis-primary">Data</th>
              <th class="text-right">Size</th>
              <th class="hidden text-right sm:table-cell">Records</th>
              <th class="hidden sm:table-cell">Oldest</th>
              <th class="hidden sm:table-cell">Kept</th>
            </tr>
          </thead>
          <tbody>
            {#each storage.classes as item (item.name)}
              <tr>
                <td class="trellis-primary">
                  <span class="block font-medium"
                    >{STORAGE_LABELS[item.name] ??
                      humanizeName(item.name)}</span
                  >
                  <span class="block text-xs text-base-content/60 sm:hidden"
                    >{item.retention}{item.oldestAt
                      ? ` · oldest ${formatRelativeTime(item.oldestAt)}`
                      : ""}</span
                  >
                </td>
                <td class="text-right tabular-nums"
                  >{formatBytes(item.bytes)}</td
                >
                <td class="hidden text-right tabular-nums sm:table-cell"
                  >{item.records === undefined
                    ? "—"
                    : boundedNumber(item.records).toLocaleString()}</td
                >
                <td class="hidden text-base-content/75 sm:table-cell"
                  >{item.oldestAt ? formatRelativeTime(item.oldestAt) : "—"}</td
                >
                <td class="hidden text-base-content/75 sm:table-cell"
                  >{item.retention}</td
                >
              </tr>
            {/each}
          </tbody>
        </DataTable>
      </div>
    {/if}
  {/if}
</section>
