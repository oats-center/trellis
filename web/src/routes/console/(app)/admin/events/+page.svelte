<script lang="ts">
  import { onDestroy, tick, untrack } from "svelte";
  import { afterNavigate, goto } from "$app/navigation";
  import { resolve } from "$lib/console_paths";
  import { page } from "$app/state";
  import EmptyState from "$lib/components/EmptyState.svelte";
  import Icon from "$lib/components/Icon.svelte";
  import ColumnChart from "$lib/components/ColumnChart.svelte";
  import ConfirmationModal from "$lib/components/ConfirmationModal.svelte";
  import DataPanel from "$lib/components/DataPanel.svelte";
  import DataTable from "$lib/components/DataTable.svelte";
  import LoadingState from "$lib/components/LoadingState.svelte";
  import MetricsLedger from "$lib/components/MetricsLedger.svelte";
  import Notice from "$lib/components/Notice.svelte";
  import PageToolbar from "$lib/components/PageToolbar.svelte";
  import Panel from "$lib/components/Panel.svelte";
  import StatusBadge from "$lib/components/StatusBadge.svelte";
  import { boundedNumber, errorMessage, formatDate } from "$lib/format";
  import { getConnection, getTrellis } from "$lib/trellis";
  import {
    consumerStatus,
    type ConsumerStatus,
    DetailOwnership,
    type OptionalReadState,
    projectEventsHealthLedger,
    runDeadLetterMutation,
  } from "$lib/console/events_detail.ts";
  import {
    beginOwnedWatch,
    LiveSubscription,
    RefreshScheduler,
    type WatchAttempt,
  } from "$lib/console/live_refresh.ts";
  import { classifyMutationError } from "$lib/console/mutation.ts";
  import {
    classifyScope,
    inferWorkspaceLabel,
    matchesScopeFilter,
    type ScopeFilter,
  } from "$lib/console/scope.ts";
  import {
    decodeKnownJsonBytes,
    projectConsoleError,
  } from "$lib/console/display_value.ts";
  import {
    apiLabel,
    deliveryStatus,
    errorText,
    eventCheckLabel,
    friendlyDuration,
    sentenceName,
  } from "$lib/console/plain_labels.ts";
  import { PanelPages } from "$lib/console/panel_pages.svelte.ts";
  import { createServiceNames } from "$lib/console/service_names.svelte.ts";
  import { type apis } from "$lib/trellis-apis";
  import { newId } from "@oatscenter/trellis";

  const names = createServiceNames();

  type WindowValue = "15m" | "1h" | "6h" | "24h" | "7d";
  type EventVerificationStatus =
    | "verified"
    | "missing-proof"
    | "invalid-signature"
    | "missing-session"
    | "subject-denied"
    | "outside-session-window"
    | "auth-unavailable";
  type Focus =
    | "exceptions"
    | "all"
    | "unresolved"
    | "malformed"
    | "largest"
    | EventVerificationStatus;
  type EventTypeRef = { ownerContractId: string; ownerEventName: string };
  type ConsumerManagedBy = "authority" | "platform" | "external";

  type EventRow = apis.events.QueryOutput["items"][number];
  type DeadLetter = apis.events.DeadLettersQueryOutput["items"][number];
  type DeadLetterDetail = apis.events.DeadLettersInspectOutput["deadLetter"];

  /** An event's data, decoded for display when it is JSON or text. */
  type EventData =
    | { kind: "value"; value: unknown }
    | { kind: "text"; text: string }
    | { kind: "bytes"; size: number };

  type EventInspect = {
    event: EventRow;
    data?: EventData;
  };

  type ConsumerRow = {
    resourceId: string;
    deploymentId?: string;
    contractId?: string;
    group?: string;
    stream: string;
    consumerName: string;
    filterSubjects: string[];
    managedBy: ConsumerManagedBy;
    status: ConsumerStatus;
    pending: number;
    ackPending: number;
    waitingPulls: number;
    redelivered?: number;
    oldestPendingAt?: string;
    /** Failed deliveries awaiting a decision, counted by the server. */
    deadLetters: number;
  };

  const trellis = getTrellis();
  const connection = getConnection();
  const rpcTimeout = 10_000;
  const pageLimit = 40;
  /** Rows each side panel loads at a time; "Show more" adds another page. */
  const panelPageSize = 20;
  /** Services listening for one event, shown in that event's details. */
  const eventConsumerLimit = 50;
  /** Server statuses the "Services behind" view lists. */
  const attentionStatuses: apis.events.ConsumersQueryInput["status"] = [
    "behind",
    "saturated",
    "inactive",
    "failing",
    "missing",
    "orphaned",
  ];
  const windows: Array<{
    value: WindowValue;
    label: string;
    title: string;
    minutes: number;
  }> = [
    { value: "15m", label: "15m", title: "Last 15 minutes", minutes: 15 },
    { value: "1h", label: "1h", title: "Last hour", minutes: 60 },
    { value: "6h", label: "6h", title: "Last 6 hours", minutes: 360 },
    { value: "24h", label: "24h", title: "Last 24 hours", minutes: 1_440 },
    { value: "7d", label: "7d", title: "Last 7 days", minutes: 10_080 },
  ];
  const verificationIssues: EventVerificationStatus[] = [
    "missing-proof",
    "invalid-signature",
    "missing-session",
    "subject-denied",
    "outside-session-window",
    "auth-unavailable",
  ];
  type View = "overview" | "log";
  const views: Array<{ value: View; label: string }> = [
    { value: "overview", label: "Overview" },
    { value: "log", label: "Event log" },
  ];
  type Measure = "events" | "data" | "problems";
  const measures: Array<{ value: Measure; label: string; unit: string }> = [
    { value: "events", label: "Events", unit: "events" },
    { value: "data", label: "Data", unit: "bytes" },
    {
      value: "problems",
      label: "Problems",
      unit: "events that couldn't be verified",
    },
  ];
  const eventTypeLimit = 8;
  const listTabs: Array<{ value: Focus; label: string }> = [
    { value: "all", label: "All" },
    { value: "exceptions", label: "Problems" },
    { value: "largest", label: "Largest" },
  ];

  let loading = $state(true);
  let refreshing = $state(false);
  let error = $state<string | null>(null);
  let unavailableMessage = $state<string | null>(null);
  let feedOnline = $state(false);
  let feedMessage = $state<string | null>(null);
  let rows = $state.raw<EventRow[]>([]);
  let metrics = $state.raw<apis.events.MetricsOutput | null>(null);
  let diagnostics = $state.raw<apis.events.DiagnosticsOutput | null>(null);
  let openDeadLetter = $state<string | null>(null);
  let deadLetterDetail = $state.raw<DeadLetterDetail | null>(null);
  let deadLetterError = $state<Record<string, string>>({});
  let deadLetterBusy = $state<string | null>(null);
  // Why the last retry or dismiss was refused. It stays when the list is
  // reread, even once that delivery has left it.
  let deadLetterActionError = $state<string | null>(null);
  let confirmationModal: ConfirmationModal | undefined = $state();
  let selectedEvent = $state.raw<EventInspect | null>(null);
  /** The event row whose details are open beneath it. */
  let openEventKey = $state<string | null>(null);
  let selectedConsumer = $state.raw<ConsumerRow | null>(null);
  /** The services the open event is delivered to, read when it opens. */
  let eventDelivery = $state.raw<
    | { state: "pending" }
    | { state: "ready"; consumers: ConsumerRow[]; more: boolean }
    | { state: "unavailable" }
  >({ state: "pending" });
  let detailLoading = $state(false);
  let detailError = $state<string | null>(null);
  let focus = $state<Focus>(
    asEventFocus(page.url.searchParams.get("focus")) ?? "all",
  );
  /** A link that names which events to show opens the log; otherwise the overview. */
  let view = $state<View>(viewOf(page.url));
  let measure = $state<Measure>("events");
  let showAllEventTypes = $state(false);
  let handledFocusParam = page.url.searchParams.get("focus");
  /**
   * Completion status of each optional read, separate from its value.
   *
   * A successful empty result is ready/empty; a failed, denied, or
   * not-yet-completed read is not, and must never be presented as a numeric
   * zero or a healthy-empty state for the same data.
   */
  let metricsState = $state<OptionalReadState>("pending");
  /** The window the retained metrics belong to, so a window change cannot show them. */
  let metricsScope = $state<WindowValue | null>(null);

  afterNavigate(() => {
    view = viewOf(page.url);
    const value = page.url.searchParams.get("focus");
    if (value === handledFocusParam) return;
    handledFocusParam = value;
    const next = asEventFocus(value);
    if (next && next !== focus) {
      focus = next;
      cursor = undefined;
      cursorBackStack = [];
      invalidateDetails();
      void requestSnapshot();
    }
  });
  let selectedEventType = $state.raw<EventTypeRef | null>(null);
  let attentionConsumersOnly = $state(false);
  /**
   * Delivery status, problems first. The server filters and orders it, so the
   * panel reads one page however many services there are.
   */
  const consumerPages = new PanelPages<ConsumerRow>({
    pageSize: panelPageSize,
    filterKey: () => String(attentionConsumersOnly),
    read: async (page) => {
      const result = await trellis
        .consumersQuery(
          {
            order: "attention",
            status: attentionConsumersOnly ? attentionStatuses : undefined,
            page,
          },
          { timeout: rpcTimeout },
        )
        .orThrow();
      return {
        items: result.items
          .map(toConsumerRow)
          .filter((row): row is ConsumerRow => row !== null),
        nextCursor: result.page.nextCursor,
      };
    },
    identity: (consumer) => `${consumer.stream}:${consumer.consumerName}`,
  });
  /** Deliveries still awaiting a decision, newest first, for the chosen service if any. */
  const deadLetterPages = new PanelPages<DeadLetter>({
    pageSize: panelPageSize,
    filterKey: () => selectedConsumer?.resourceId ?? "",
    read: async (page) => {
      const result = await trellis
        .deadLettersQuery(
          {
            resourceId: selectedConsumer?.resourceId,
            state: ["dead", "replayPending", "replaying"],
            page,
          },
          { timeout: rpcTimeout },
        )
        .orThrow();
      return { items: result.items, nextCursor: result.page.nextCursor };
    },
    identity: (deadLetter) => deadLetter.deadLetterId,
  });
  let searchText = $state("");
  let scopeFilter = $state<ScopeFilter>("all");
  let ownerContractId = $state("");
  let publisherDeploymentId = $state("");
  let windowValue = $state<WindowValue>("1h");
  let cursor = $state<string | undefined>();
  let cursorBackStack = $state<string[]>([]);
  let nextCursor = $state<string | undefined>();
  let lastUpdated = $state<Date | null>(null);

  let loadSequence = 0;
  let deadLetterSequence = 0;
  let deadLetterBusyGeneration = 0;
  let disposed = false;
  let queryEpoch = 0;
  let selectionEpoch = 0;
  /**
   * Semantic identity of the committed list query. Changing focus, filters,
   * window, or page invalidates every detail read that belonged to the old
   * query, so a late response cannot repopulate the detail area.
   */
  let listKey = $state("");
  type DesiredQuery = {
    key: string;
    eventQuery: apis.events.QueryInput;
    metricsInput: apis.events.MetricsInput;
    window: WindowValue;
  };
  let desiredQuery: DesiredQuery = {
    key: "",
    eventQuery: { page: { limit: pageLimit }, window: "1h" },
    metricsInput: { window: "1h" },
    window: "1h",
  };
  const detailOwnership = new DetailOwnership();
  let watchAttempt: WatchAttempt<unknown> | null = null;
  let subscription: LiveSubscription | null = null;
  let metricsError = $state<string | null>(null);
  let diagnosticsError = $state<string | null>(null);
  let snapshotShowsLoading = true;
  const refreshScheduler = new RefreshScheduler({
    canRefresh: () =>
      !disposed &&
      document.visibilityState === "visible" &&
      connection.status.phase === "connected",
    onRefresh: () => {
      const showLoading = snapshotShowsLoading;
      snapshotShowsLoading = false;
      return readSnapshot(showLoading);
    },
    onRefreshError: (cause) => {
      error = errorMessage(cause);
    },
  });

  const windowOption = $derived(
    windows.find((option) => option.value === windowValue) ?? windows[1],
  );
  const visibleMetricsState = $derived<OptionalReadState>(
    metricsScope === windowValue ? metricsState : "pending",
  );
  const metricsReady = $derived(
    visibleMetricsState === "ready" && metrics !== null,
  );
  const eventTypesByCount = $derived.by(() =>
    [...(metrics?.summary.eventTypes ?? [])].sort((a, b) =>
      boundedNumber(b.count - a.count),
    ),
  );
  const consumers = $derived(consumerPages.items);
  const deadLetters = $derived(deadLetterPages.items);
  const attentionConsumers = $derived(consumers.filter(isAttentionConsumer));
  const displayedConsumers = $derived(
    attentionConsumersOnly ? attentionConsumers : consumers,
  );
  /**
   * Problems come first, so the count is exact once the loaded page reaches a
   * service that needs nothing, or the list ends.
   */
  const attentionComplete = $derived(
    !consumerPages.hasMore ||
      (!attentionConsumersOnly &&
        consumers.some((consumer) => !isAttentionConsumer(consumer))),
  );
  const consumersByResource = $derived(
    new Map(consumers.map((consumer) => [consumer.resourceId, consumer])),
  );
  const failedDeliveries = $derived(
    metricsReady && metrics
      ? metrics.summary.deadLettersByState.dead
      : undefined,
  );
  const measureOption = $derived(
    measures.find((option) => option.value === measure) ?? measures[0],
  );
  const chartPoints = $derived(
    metricsReady && metrics
      ? metrics.buckets.map((bucket) => ({
          ...bucketLabel(bucket.start),
          value: boundedNumber(
            measure === "data"
              ? bucket.payloadSizeBytes
              : measure === "problems"
                ? bucket.integrityExceptions
                : bucket.total,
          ),
        }))
      : [],
  );
  const shownEventTypes = $derived(
    showAllEventTypes
      ? eventTypesByCount
      : eventTypesByCount.slice(0, eventTypeLimit),
  );
  /** Figures for the period that the health summary doesn't already give. */
  const figures = $derived.by(() => {
    if (!metricsReady || !metrics) return [];
    const summary = metrics.summary;
    const total = boundedNumber(summary.total);
    const bytes = boundedNumber(summary.payloadSizeBytes);
    const verified = boundedNumber(summary.byVerificationStatus.verified ?? 0n);
    const busiest = metrics.buckets.reduce<
      (typeof metrics.buckets)[number] | undefined
    >(
      (best, bucket) => (!best || bucket.total > best.total ? bucket : best),
      undefined,
    );
    const items: Array<{ label: string; value: string; detail?: string }> = [
      {
        label: "Data published",
        value: formatBytes(bytes),
        detail:
          total > 0
            ? `${formatBytes(bytes / total)} per event on average`
            : undefined,
      },
      {
        label: "Event types",
        value: summary.eventTypes.length.toLocaleString(),
        detail: `${summary.uniqueSubjects.toLocaleString()} distinct subjects`,
      },
      {
        label: "Verified",
        value: total > 0 ? `${((verified / total) * 100).toFixed(1)}%` : "—",
        detail: `${verified.toLocaleString()} of ${total.toLocaleString()} events`,
      },
      {
        label: "Busiest moment",
        value:
          busiest && busiest.total > 0n ? busiest.total.toLocaleString() : "—",
        detail:
          busiest && busiest.total > 0n
            ? `events from ${bucketLabel(busiest.start).label}`
            : "No events yet",
      },
    ];
    if (diagnostics?.retainedFrom)
      items.push({
        label: "History kept from",
        value: formatDate(diagnostics.retainedFrom),
        detail: diagnostics.prunedBefore
          ? "Older events are removed on schedule"
          : undefined,
      });
    return items;
  });
  const checkRows = $derived.by(() => {
    if (!metricsReady || !metrics) return [];
    const verified = {
      focus: "verified" as Focus,
      label: "Verified",
      count: verificationCount("verified"),
      problem: false,
    };
    return [
      verified,
      ...problemCounts.map((item) => ({ ...item, problem: true })),
    ].map((row) => ({ ...row, detail: checkExplanation(row.focus) }));
  });
  const problemCounts = $derived.by(() => {
    if (!metricsReady || !metrics) return [];
    const counts: Array<{ focus: Focus; label: string; count: bigint }> =
      verificationIssues.map((status) => ({
        focus: status as Focus,
        label: eventCheckLabel(status, "resolved").label,
        count: verificationCount(status),
      }));
    counts.push({
      focus: "unresolved",
      label: "Unknown event type",
      count: metrics.summary.byResolution.unresolved ?? 0n,
    });
    counts.push({
      focus: "malformed",
      label: "Unreadable",
      count: metrics.summary.byResolution.malformed ?? 0n,
    });
    return counts.filter((item) => item.count > 0n);
  });

  function objectRecord(value: unknown): Record<string, unknown> {
    return value && typeof value === "object" && !Array.isArray(value)
      ? (value as Record<string, unknown>)
      : {};
  }

  function stringValue(value: unknown): string | undefined {
    return typeof value === "string" && value.length > 0 ? value : undefined;
  }

  function numberValue(value: unknown): number | undefined {
    if (typeof value === "bigint") return boundedNumber(value);
    return typeof value === "number" && Number.isFinite(value)
      ? value
      : undefined;
  }

  function stringArray(value: unknown): string[] {
    return Array.isArray(value)
      ? value.filter((entry): entry is string => typeof entry === "string")
      : [];
  }

  function isVerificationStatus(
    value: unknown,
  ): value is EventVerificationStatus {
    return (
      value === "verified" ||
      verificationIssues.includes(value as EventVerificationStatus)
    );
  }

  function isConsumerManagedBy(value: unknown): value is ConsumerManagedBy {
    return (
      value === "authority" || value === "platform" || value === "external"
    );
  }

  function toConsumerRow(value: unknown): ConsumerRow | null {
    const row = objectRecord(value);
    const stream = stringValue(row.stream);
    const name = stringValue(row.consumerName);
    if (!stream || !name) return null;
    const managedBy = isConsumerManagedBy(row.managedBy)
      ? row.managedBy
      : stringValue(row.deploymentId)
        ? "authority"
        : "external";
    return {
      resourceId: stringValue(row.resourceId) ?? "",
      deploymentId: stringValue(row.deploymentId),
      contractId: stringValue(row.contractId),
      group: stringValue(row.group),
      stream,
      consumerName: name,
      filterSubjects: stringArray(row.filterSubjects),
      managedBy,
      status:
        managedBy === "external" ? "unmanaged" : consumerStatus(row.status),
      pending: numberValue(row.pending) ?? 0,
      ackPending: numberValue(row.ackPending) ?? 0,
      waitingPulls: numberValue(row.waitingPulls) ?? 0,
      redelivered: numberValue(row.redelivered),
      oldestPendingAt: stringValue(row.oldestPendingAt),
      deadLetters: numberValue(row.deadLetters) ?? 0,
    };
  }

  /** Event data is shown as fields when it is JSON, as text, or by size. */
  function decodeData(payload: Uint8Array | undefined): EventData | undefined {
    if (!payload) return undefined;
    const decoded = decodeKnownJsonBytes(payload);
    if (decoded.ok) return { kind: "value", value: decoded.value };
    try {
      return {
        kind: "text",
        text: new TextDecoder("utf-8", { fatal: true }).decode(payload),
      };
    } catch {
      return { kind: "bytes", size: payload.byteLength };
    }
  }

  function isAttentionConsumer(consumer: ConsumerRow): boolean {
    return deliveryStatus(consumer.status).attention;
  }

  function verificationCount(status: EventVerificationStatus): bigint {
    const counts = metrics?.summary.byVerificationStatus;
    if (!counts) return 0n;
    switch (status) {
      case "verified":
        return counts.verified ?? 0n;
      case "missing-proof":
        return counts.missingProof ?? 0n;
      case "invalid-signature":
        return counts.invalidSignature ?? 0n;
      case "missing-session":
        return counts.missingSession ?? 0n;
      case "subject-denied":
        return counts.subjectDenied ?? 0n;
      case "outside-session-window":
        return counts.outsideSessionWindow ?? 0n;
      case "auth-unavailable":
        return counts.authUnavailable ?? 0n;
      default: {
        const exhaustive: never = status;
        return exhaustive;
      }
    }
  }

  /** The service a delivery goes to, by name wherever Trellis knows it. */
  function consumerName(consumer: ConsumerRow): string {
    const named = names.deployment(consumer.deploymentId);
    if (named) return named;
    if (consumer.managedBy === "platform" && consumer.contractId)
      return `Trellis ${apiLabel(consumer.contractId).toLowerCase()}`;
    return sentenceName(consumer.consumerName);
  }

  /** One short line saying how a service's deliveries stand. */
  function consumerSummary(consumer: ConsumerRow): string {
    const parts: string[] = [];
    if (consumer.deadLetters > 0)
      parts.push(`${consumer.deadLetters.toLocaleString()} failed`);
    if (consumer.pending > 0)
      parts.push(`${consumer.pending.toLocaleString()} waiting`);
    if (consumer.oldestPendingAt)
      parts.push(`oldest ${ageLabel(consumer.oldestPendingAt)}`);
    if (parts.length === 0)
      return consumer.ackPending > 0
        ? `${consumer.ackPending} in progress`
        : "Nothing waiting";
    return parts.join(" · ");
  }

  function deliveryExplanation(consumer: ConsumerRow): string {
    switch (consumer.status) {
      case "current":
        return "Has every event it listens for.";
      case "processing":
        return "Handling events right now; nothing is waiting.";
      case "behind":
        return "Events are waiting for this service to pick them up.";
      case "saturated":
        return "Handling as many events as it is allowed to at once; more are waiting.";
      case "failing":
        return "Some events are being delivered again after the service didn't finish them.";
      case "inactive":
        return "Events are waiting and nothing is picking them up. Check that the service is running.";
      case "missing":
        return "This service should receive events but its subscription doesn't exist.";
      case "orphaned":
        return "A subscription remains for a service that no longer exists.";
      case "unmanaged":
        return "Set up outside Trellis.";
      default:
        return "";
    }
  }

  const ledgerItems = $derived(
    projectEventsHealthLedger({
      metricsState: visibleMetricsState,
      consumersState: consumerPages.state,
      total: metricsReady && metrics ? metrics.summary.total : undefined,
      integrityExceptions:
        metricsReady && metrics
          ? metrics.summary.integrityExceptions
          : undefined,
      failedDeliveries,
      windowMinutes: windowOption.minutes,
      attentionConsumers: attentionConsumers.length,
      attentionComplete,
      shownConsumers: consumers.length,
      consumersComplete: !consumerPages.hasMore,
      // The overview shows every kind of event, so no card is a chosen filter there.
      focus: view === "log" ? focus : "",
      attentionConsumersOnly,
      failedActive: false,
    }),
  );

  async function handleLedgerSelect(id: string) {
    if (id === "consumers") {
      attentionConsumersOnly = !attentionConsumersOnly;
      void consumerPages.reload();
      await showView("overview");
      document
        .querySelector(".consumer-health")
        ?.scrollIntoView({ behavior: "smooth", block: "start" });
    } else if (id === "failed") {
      selectConsumer(null);
      await showView("overview");
      document
        .getElementById("failed-deliveries")
        ?.scrollIntoView({ behavior: "smooth", block: "start" });
    } else if (id === "all" || id === "exceptions") {
      openFocus(id);
    }
  }

  function viewOf(url: URL): View {
    return url.searchParams.get("view") === "log" ||
      url.searchParams.has("focus")
      ? "log"
      : "overview";
  }

  async function showView(next: View): Promise<void> {
    if (next === view) return;
    view = next;
    const base = resolve("/admin/events");
    await goto(next === "log" ? `${base}?view=log` : base, {
      noScroll: true,
      keepFocus: true,
    });
    await tick();
  }

  /** Opens the log showing one kind of event. */
  function openFocus(value: Focus) {
    selectedEventType = null;
    selectFocus(value);
    void showView("log");
  }

  /** Opens the log showing only one event type. */
  function openEventType(eventType: EventTypeRef) {
    // Metrics rows carry bigint counts; the filter keeps only the identity.
    const { ownerContractId, ownerEventName } = eventType;
    selectedEventType = { ownerContractId, ownerEventName };
    if (focus !== "all" && focus !== "largest") focus = "all";
    resetAndLoad();
    void showView("log");
  }

  function checkExplanation(value: Focus): string {
    switch (value) {
      case "verified":
        return "Signed by a known sender allowed to publish it";
      case "missing-proof":
        return "Carried no signature";
      case "invalid-signature":
        return "The signature doesn't match the event";
      case "missing-session":
        return "The sender wasn't signed in";
      case "subject-denied":
        return "The sender isn't allowed to publish this event";
      case "outside-session-window":
        return "Sent before or after the sender's session";
      case "auth-unavailable":
        return "Sign-in wasn't reachable to check the sender";
      case "unresolved":
        return "No API declares this event";
      case "malformed":
        return "The event couldn't be read";
      default:
        return "";
    }
  }

  function eventTypeKey(eventType: EventTypeRef): string {
    return `${eventType.ownerContractId}:${eventType.ownerEventName}`;
  }

  function chooseEventType(key: string) {
    const match = eventTypesByCount.find(
      (eventType) => eventTypeKey(eventType) === key,
    );
    selectedEventType = match
      ? {
          ownerContractId: match.ownerContractId,
          ownerEventName: match.ownerEventName,
        }
      : null;
    if (selectedEventType && focus !== "all" && focus !== "largest")
      focus = "all";
    resetAndLoad();
  }

  function share(count: bigint): number {
    const total = metrics ? boundedNumber(metrics.summary.total) : 0;
    return total > 0 ? boundedNumber(count) / total : 0;
  }

  function shareLabel(count: bigint): string {
    const value = share(count) * 100;
    return value >= 10 || value === 0
      ? `${Math.round(value)}%`
      : `${value.toFixed(1)}%`;
  }

  function formatBytes(bytes: number): string {
    if (bytes < 1024) return `${Math.round(bytes)} B`;
    if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
    if (bytes < 1024 * 1024 * 1024)
      return `${(bytes / (1024 * 1024)).toFixed(1)} MB`;
    return `${(bytes / (1024 * 1024 * 1024)).toFixed(1)} GB`;
  }

  function ageLabel(value: string | undefined): string {
    if (!value) return "-";
    const time = new Date(value).getTime();
    return Number.isNaN(time) ? value : friendlyDuration(Date.now() - time);
  }

  function bucketLabel(iso: string): { label: string; tick: string } {
    const date = new Date(iso);
    return {
      label: date.toLocaleString(undefined, {
        dateStyle: "medium",
        timeStyle: "short",
      }),
      tick:
        windowValue === "7d"
          ? date.toLocaleDateString(undefined, { weekday: "short" })
          : date.toLocaleTimeString(undefined, {
              hour: "2-digit",
              minute: "2-digit",
            }),
    };
  }

  /** "events.v1.<api>.Connections.Opened" → "Connections.Opened". */
  function subjectEventName(subject: string): string {
    const parts = subject.split(".");
    return parts[0] === "events" && parts.length > 3
      ? parts.slice(3).join(".")
      : (parts.at(-1) ?? subject);
  }

  function eventLabel(row: {
    ownerEventName?: string;
    subject: string;
  }): string {
    return sentenceName(row.ownerEventName ?? subjectEventName(row.subject));
  }

  function publisherLabel(row: EventRow): string {
    const named = names.deployment(row.publisherDeploymentId);
    if (named) return named;
    if (row.publisherKind === "user") return "A person";
    if (row.publisherKind === "device") return "A device";
    if (row.publisherKind === "service") return "A service";
    return "Unknown sender";
  }

  function focusTitle(value: Focus): string {
    if (value === "exceptions") return "Events that couldn't be verified";
    if (value === "all") return "Recent events";
    if (value === "largest") return "Largest events";
    if (value === "unresolved") return "Events of an unknown type";
    if (value === "malformed") return "Unreadable events";
    return `Events: ${eventCheckLabel(value, "resolved").label.toLowerCase()}`;
  }

  function buildEventQuery(): apis.events.QueryInput {
    const input: apis.events.QueryInput = {
      includeEventTypes: selectedEventType ? [selectedEventType] : undefined,
      page: { cursor, limit: pageLimit },
      ownerContractId: ownerContractId.trim() || undefined,
      publisherDeploymentId: publisherDeploymentId.trim() || undefined,
      search: searchText.trim() || undefined,
      sort: {
        field: focus === "largest" ? "payloadSize" : "eventTime",
        direction: "desc",
      },
      window: windowValue,
    };
    if (focus === "exceptions")
      return { ...input, integrityExceptionOnly: true };
    if (focus === "unresolved" || focus === "malformed")
      return { ...input, resolution: [focus] };
    if (isVerificationStatus(focus))
      return { ...input, verificationStatus: [focus] };
    return input;
  }

  function unavailableText(loadError: unknown): string | null {
    const projected = projectConsoleError(loadError);
    const code = projected.code;
    const message = errorMessage(loadError);
    const normalized = message.toLowerCase();
    if (
      code === "trellis.request.denied" ||
      code === "not_authorized" ||
      code === "not_allowed" ||
      normalized.includes("permissions violation")
    ) {
      return "You haven't allowed the Console to see events. Use Change access on your account to allow it.";
    }
    if (
      code === "trellis.request.unavailable" ||
      normalized.includes("no responders") ||
      normalized.includes("not currently reachable") ||
      normalized.includes("inactive contract")
    ) {
      return "The events service isn't running, so event history and failed deliveries can't be shown.";
    }
    return null;
  }

  function commitQueryChange(): void {
    const key = currentListKey();
    if (key === desiredQuery.key && key === listKey) return;
    queryEpoch += 1;
    listKey = key;
    desiredQuery = {
      key,
      eventQuery: buildEventQuery(),
      metricsInput: { window: windowValue },
      window: windowValue,
    };
    detailOwnership.setListKey(key);
  }

  function requestSnapshot(showLoading = true) {
    commitQueryChange();
    if (showLoading) snapshotShowsLoading = true;
    return refreshScheduler.refreshNow();
  }

  async function readSnapshot(showLoading = true) {
    if (disposed) return;
    const sequence = ++loadSequence;
    const capturedQuery = desiredQuery;
    const capturedEpoch = queryEpoch;
    const requestedWindow = capturedQuery.window;
    if (showLoading) loading = true;
    else refreshing = true;
    const current = () =>
      !disposed &&
      sequence === loadSequence &&
      capturedEpoch === queryEpoch &&
      capturedQuery.key === desiredQuery.key;
    // The event query is primary and renders as soon as it returns. Delivery
    // health, metrics, diagnostics, and failed deliveries each render when
    // they arrive: a slow, denied, or failed optional read never holds back
    // or blanks permitted event rows.
    const primary = trellis
      .eventsQuery(capturedQuery.eventQuery, { timeout: rpcTimeout })
      .orThrow()
      .then(
        (result) => {
          if (!current()) return;
          error = null;
          unavailableMessage = null;
          rows = result.items;
          nextCursor = result.page.nextCursor;
          lastUpdated = new Date();
          loading = false;
        },
        (cause: unknown) => {
          if (!current()) return;
          const unavailable = unavailableText(cause);
          if (unavailable) unavailableMessage = unavailable;
          else error = errorMessage(cause);
          rows = [];
          nextCursor = undefined;
          loading = false;
        },
      );
    const metricsRead = trellis
      .eventsMetrics(capturedQuery.metricsInput, { timeout: rpcTimeout })
      .orThrow()
      .then(
        (result) => {
          if (!current()) return;
          metrics = result;
          metricsState = "ready";
          metricsScope = requestedWindow;
          metricsError = null;
        },
        (cause: unknown) => {
          if (!current()) return;
          metrics = null;
          metricsState = "unavailable";
          metricsScope = requestedWindow;
          metricsError = errorMessage(cause);
        },
      );
    const diagnosticsRead = trellis
      .diagnostics({}, { timeout: rpcTimeout })
      .orThrow()
      .then(
        (result) => {
          if (!current()) return;
          diagnostics = result;
          diagnosticsError = null;
        },
        (cause: unknown) => {
          if (!current()) return;
          diagnostics = null;
          diagnosticsError = errorMessage(cause);
        },
      );
    // A refresh stays one request group: the next one starts after all of
    // these settle.
    await Promise.allSettled([
      primary,
      consumerPages.reload(),
      metricsRead,
      diagnosticsRead,
      deadLetterPages.reload(),
    ]);
    if (current()) {
      loading = false;
      refreshing = false;
    }
  }

  function currentListKey(): string {
    return JSON.stringify([
      focus,
      selectedEventType?.ownerContractId ?? null,
      selectedEventType?.ownerEventName ?? null,
      ownerContractId,
      publisherDeploymentId,
      searchText.trim(),
      windowValue,
      cursor ?? null,
    ]);
  }

  /**
   * Ends every detail read that belonged to the previous list query. Call this
   * before starting the next list read whenever the semantic query changes.
   */
  function invalidateDetails(): void {
    detailOwnership.invalidate();
    selectionEpoch += 1;
    ++deadLetterSequence;
    selectedEvent = null;
    openEventKey = null;
    selectedConsumer = null;
    openDeadLetter = null;
    deadLetterDetail = null;
    detailError = null;
    detailLoading = false;
    deadLetterError = {};
    deadLetterActionError = null;
  }

  function resetAndLoad() {
    cursor = undefined;
    cursorBackStack = [];
    invalidateDetails();
    void requestSnapshot();
  }

  function selectFocus(value: Focus) {
    focus = value;
    resetAndLoad();
  }

  function asEventFocus(value: string | null): Focus | null {
    if (
      value === "all" ||
      value === "exceptions" ||
      value === "unresolved" ||
      value === "malformed" ||
      value === "largest"
    )
      return value;
    if (isVerificationStatus(value)) return value;
    return null;
  }

  function clearEventFilters() {
    searchText = "";
    ownerContractId = "";
    publisherDeploymentId = "";
    selectedEventType = null;
    resetAndLoad();
  }

  function selectPublisher(deployment: string | undefined) {
    if (!deployment) return;
    publisherDeploymentId = deployment;
    if (focus === "exceptions") focus = "all";
    resetAndLoad();
  }

  function eventKey(row: EventRow): string {
    return row.eventId ?? String(row.streamSequence);
  }

  const workspaceLabel = $derived(
    inferWorkspaceLabel(
      rows.map((r) => r.ownerContractId ?? r.subject),
      "Workspace",
    ),
  );
  const visibleRows = $derived(
    rows.filter((row) =>
      matchesScopeFilter(
        classifyScope(row.ownerContractId, row.subject),
        scopeFilter,
      ),
    ),
  );

  /** Opens a row's details beneath it, or closes them when already open. */
  async function toggleEvent(row: EventRow) {
    if (openEventKey === eventKey(row)) {
      detailOwnership.invalidate();
      openEventKey = null;
      selectedEvent = null;
      detailLoading = false;
      return;
    }
    openEventKey = eventKey(row);
    await inspectEvent(row);
  }

  async function inspectEvent(row: EventRow) {
    const token = detailOwnership.begin(
      "event",
      row.eventId ?? String(row.streamSequence),
    );
    ++deadLetterSequence;
    // Selecting B clears A's visible detail synchronously.
    detailLoading = true;
    detailError = null;
    selectedEvent = null;
    eventDelivery = { state: "pending" };
    void trellis
      .consumersQuery(
        { subject: row.subject, page: { limit: eventConsumerLimit } },
        { timeout: rpcTimeout },
      )
      .orThrow()
      .then(
        (result) => {
          if (!detailOwnership.owns(token) || disposed) return;
          eventDelivery = {
            state: "ready",
            consumers: result.items
              .map(toConsumerRow)
              .filter((consumer): consumer is ConsumerRow => consumer !== null),
            more: result.page.nextCursor !== undefined,
          };
        },
        () => {
          if (!detailOwnership.owns(token) || disposed) return;
          eventDelivery = { state: "unavailable" };
        },
      );
    try {
      const input: apis.events.InspectInput = row.eventId
        ? { eventId: row.eventId }
        : { streamSequence: row.streamSequence };
      const detail = await trellis
        .eventsInspect(input, { timeout: rpcTimeout })
        .orThrow();
      if (!detailOwnership.owns(token) || disposed) return;
      selectedEvent = {
        event: detail.event.row,
        data: decodeData(detail.event.payload),
      };
    } catch (inspectError) {
      if (!detailOwnership.owns(token) || disposed) return;
      detailError = errorMessage(inspectError);
      selectedEvent = { event: row };
    } finally {
      if (detailOwnership.owns(token) && !disposed) detailLoading = false;
    }
  }

  /** Selecting a service narrows the failed deliveries to it. */
  function selectConsumer(row: ConsumerRow | null) {
    selectionEpoch += 1;
    ++deadLetterSequence;
    openDeadLetter = null;
    deadLetterDetail = null;
    if (!row || selectedConsumer?.resourceId === row.resourceId) {
      if (selectedConsumer) {
        selectedConsumer = null;
        void deadLetterPages.reload();
      }
      return;
    }
    detailOwnership.begin("consumer", row.consumerName);
    selectedConsumer = row;
    void deadLetterPages.reload();
  }

  async function toggleDeadLetter(deadLetter: DeadLetter) {
    if (openDeadLetter === deadLetter.deadLetterId) {
      openDeadLetter = null;
      deadLetterDetail = null;
      return;
    }
    const sequence = ++deadLetterSequence;
    openDeadLetter = deadLetter.deadLetterId;
    deadLetterDetail = null;
    deadLetterError = { ...deadLetterError, [deadLetter.deadLetterId]: "" };
    try {
      const result = await trellis
        .deadLettersInspect(
          {
            resourceId: deadLetter.resourceId,
            deadLetterId: deadLetter.deadLetterId,
          },
          { timeout: rpcTimeout },
        )
        .orThrow();
      if (
        sequence === deadLetterSequence &&
        !disposed &&
        openDeadLetter === deadLetter.deadLetterId
      )
        deadLetterDetail = result.deadLetter;
    } catch (cause) {
      if (sequence === deadLetterSequence && !disposed)
        deadLetterError = {
          ...deadLetterError,
          [deadLetter.deadLetterId]: errorMessage(cause),
        };
    }
  }

  function deadLetterService(deadLetter: DeadLetter): string {
    const consumer = consumersByResource.get(deadLetter.resourceId);
    return consumer ? consumerName(consumer) : "A service";
  }

  /** Who the open event goes to, as far as the Console may see. */
  function deliveredTo(): string {
    if (eventDelivery.state === "pending") return "Loading…";
    if (eventDelivery.state === "unavailable") return "Can't be shown";
    const listed = eventDelivery.consumers.map(consumerName).join(", ");
    if (!listed) return "No service listens for it";
    return eventDelivery.more ? `${listed}, and more` : listed;
  }

  async function changeDeadLetter(
    deadLetter: DeadLetter,
    action: "replay" | "dismiss",
  ) {
    const capturedQueryEpoch = queryEpoch;
    const capturedKey = desiredQuery.key;
    const capturedSelectionEpoch = selectionEpoch;
    const owned = () =>
      !disposed &&
      capturedQueryEpoch === queryEpoch &&
      capturedKey === desiredQuery.key &&
      capturedSelectionEpoch === selectionEpoch;
    const input = {
      resourceId: deadLetter.resourceId,
      deadLetterId: deadLetter.deadLetterId,
      expectedRevision: deadLetter.revision,
      requestId: newId("request"),
    };
    const service = deadLetterService(deadLetter);
    const confirmed = await confirmationModal?.confirm({
      title:
        action === "replay"
          ? "Retry this delivery?"
          : "Dismiss this failed delivery?",
      message:
        action === "replay"
          ? `The event is sent to ${service} again.`
          : `${service} won't receive this event. This can't be undone.`,
      confirmLabel: action === "replay" ? "Retry" : "Dismiss",
    });
    if (
      !confirmed ||
      !owned() ||
      !deadLetterPages.items.some(
        (item) =>
          item.deadLetterId === input.deadLetterId &&
          item.revision === input.expectedRevision,
      )
    )
      return;
    const mutationToken = ++deadLetterBusyGeneration;
    deadLetterBusy = input.deadLetterId;
    deadLetterError = { ...deadLetterError, [deadLetter.deadLetterId]: "" };
    deadLetterActionError = null;
    try {
      await runDeadLetterMutation({
        mounted: owned,
        mutate: async () => {
          if (action === "replay")
            await trellis
              .deadLettersReplay(input, { timeout: rpcTimeout })
              .orThrow();
          else
            await trellis
              .deadLettersDismiss(input, { timeout: rpcTimeout })
              .orThrow();
        },
        followUp: async () => {
          if (!owned()) return;
          return requestSnapshot(false);
        },
        onError: (cause) => {
          if (!owned()) return;
          if (classifyMutationError(cause).kind === "unknown") {
            deadLetterError = {
              ...deadLetterError,
              [deadLetter.deadLetterId]:
                "Outcome unknown. Refresh and check this delivery before trying again.",
            };
            return;
          }
          // A refusal means the delivery changed since it was read, such as one
          // another administrator already retried or dismissed; show the
          // deliveries as they are now. Nothing is sent again.
          deadLetterActionError = errorMessage(cause);
          void requestSnapshot(false);
        },
      });
    } finally {
      if (
        !disposed &&
        deadLetterBusyGeneration === mutationToken &&
        deadLetterBusy === input.deadLetterId
      )
        deadLetterBusy = null;
    }
  }

  function goPrevious() {
    cursor = cursorBackStack.pop() || undefined;
    invalidateDetails();
    void requestSnapshot();
  }

  function goNext() {
    if (!nextCursor) return;
    cursorBackStack.push(cursor ?? "");
    cursor = nextCursor;
    invalidateDetails();
    void requestSnapshot();
  }

  function startWatch() {
    stopWatch();
    const live = new LiveSubscription({
      subscribe: async () => {
        const attempt = beginOwnedWatch({
          open: (signal) => trellis.eventsWatch({}, { signal }).orThrow(),
          onFrame: (frame) => {
            if (objectRecord(frame).kind !== "ready") refreshScheduler.notify();
          },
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
        feedOnline = status === "live";
        feedMessage =
          status === "reconnecting"
            ? `Live updates paused; trying again in ${((detail?.retryInMs ?? 1_000) / 1_000).toFixed(0)}s. Refresh still works.`
            : null;
      },
    });
    subscription = live;
    void live.start();
  }

  function stopWatch() {
    const attempt = watchAttempt;
    watchAttempt = null;
    attempt?.controller.abort();
    attempt?.stream?.close?.();
    void subscription?.dispose();
    subscription = null;
    feedOnline = false;
  }

  /** A hidden page or a recovered connection resumes one retained refresh. */
  function handleVisibilityChange(): void {
    if (document.visibilityState === "visible") refreshScheduler.resume();
  }

  $effect(() => {
    untrack(() => {
      void requestSnapshot();
      startWatch();
    });
    return () => {
      ++loadSequence;
      detailOwnership.invalidate();
      ++deadLetterSequence;
      stopWatch();
    };
  });

  $effect(() => {
    if (connection.status.phase === "connected") {
      untrack(() => refreshScheduler.resume());
    }
  });

  onDestroy(() => {
    disposed = true;
    ++loadSequence;
    detailOwnership.invalidate();
    ++deadLetterSequence;
    consumerPages.dispose();
    deadLetterPages.dispose();
    stopWatch();
    refreshScheduler.dispose();
  });
</script>

{#snippet showMore(
  pages: PanelPages<ConsumerRow> | PanelPages<DeadLetter>,
  label: string,
)}
  {#if pages.moreError}<p class="mt-2 text-sm text-error">
      More couldn't be loaded: {pages.moreError}
    </p>{/if}
  {#if pages.hasMore}
    <button
      type="button"
      class="btn btn-ghost btn-sm mt-2"
      disabled={pages.loadingMore}
      onclick={() => void pages.more()}
      >{pages.loadingMore ? "Loading…" : label}</button
    >
  {/if}
{/snippet}

{#snippet eventDetail(detail: EventInspect)}
  {@const event = detail.event}
  {@const check = eventCheckLabel(event.verificationStatus, event.resolution)}
  <div class="event-detail">
    {#if detailError}<Notice variant="warning" role="status"
        >Some details couldn't be loaded: {detailError}</Notice
      >{/if}
    <div class="space-y-4">
      <dl class="fact-list">
        <div>
          <dt>Published</dt>
          <dd>{formatDate(event.eventTime)}</dd>
        </div>
        <div>
          <dt>From</dt>
          <dd>{publisherLabel(event)}</dd>
        </div>
        <div>
          <dt>Check</dt>
          <dd>
            <StatusBadge
              label={check.label}
              status={check.ok ? "healthy" : "degraded"}
            />
          </dd>
        </div>
        <div>
          <dt>Delivered to</dt>
          <dd>{deliveredTo()}</dd>
        </div>
      </dl>
      <div class="min-w-0">
        {#if detail.data?.kind === "value"}<DataPanel
            value={detail.data.value}
          />
        {:else}
          <h3 class="text-sm font-semibold">Data</h3>
          <div class="mt-2">
            {#if !detail.data}<p class="text-sm text-base-content/60">
                No data was loaded.
              </p>
            {:else if detail.data.kind === "text"}<p
                class="text-sm whitespace-pre-wrap"
              >
                {detail.data.text}
              </p>
            {:else}<p class="text-sm text-base-content/60">
                This event's data isn't readable text ({formatBytes(
                  detail.data.size,
                )}).
              </p>{/if}
          </div>
        {/if}
      </div>
    </div>
  </div>
{/snippet}

<svelte:document onvisibilitychange={handleVisibilityChange} />
<svelte:head><title>Events · Trellis Console</title></svelte:head>

<section class="events-page">
  <PageToolbar
    title="Events"
    description="What your services publish, and whether it reached the services listening for it."
  >
    {#snippet meta()}
      <span
        class={[
          "badge badge-sm",
          feedOnline ? "badge-success" : "badge-neutral",
        ]}>{feedOnline ? "Live" : "Not live"}</span
      >
      {#if lastUpdated}<span class="text-xs text-base-content/55"
          >Updated {lastUpdated.toLocaleTimeString()}</span
        >{/if}
    {/snippet}
    {#snippet actions()}
      <div class="trellis-segment" role="group" aria-label="Time range">
        {#each windows as option (option.value)}
          <button
            type="button"
            title={option.title}
            class:active={windowValue === option.value}
            aria-pressed={windowValue === option.value}
            onclick={() => {
              windowValue = option.value;
              resetAndLoad();
            }}>{option.label}</button
          >
        {/each}
      </div>
      <button
        class="btn btn-outline btn-sm"
        onclick={() => {
          void requestSnapshot(false);
        }}
        disabled={loading || refreshing}
        >{refreshing ? "Refreshing" : "Refresh"}</button
      >
    {/snippet}
  </PageToolbar>

  {#if error}<Notice variant="error" role="alert">{error}</Notice>{/if}
  {#if feedMessage}<Notice variant="warning" role="status">{feedMessage}</Notice
    >{/if}

  {#if loading}
    <LoadingState label="Loading events" />
  {:else if unavailableMessage}
    <EmptyState
      title="Events can't be shown"
      description={unavailableMessage}
    />
  {:else}
    <div
      class="trellis-segment events-views"
      role="tablist"
      aria-label="Events view"
    >
      {#each views as option (option.value)}
        <button
          type="button"
          role="tab"
          aria-selected={view === option.value}
          class:active={view === option.value}
          onclick={() => showView(option.value)}>{option.label}</button
        >
      {/each}
    </div>

    <MetricsLedger
      ariaLabel="Event health summary"
      items={ledgerItems}
      onSelect={handleLedgerSelect}
    />

    {#if diagnostics?.gapDetected}
      <Notice variant="warning"
        >Some older events expired before they were recorded. History is
        complete from {diagnostics.completeSince
          ? formatDate(diagnostics.completeSince)
          : "the next recorded event"}.</Notice
      >
    {/if}
    {#if diagnostics?.catchingUp}
      <Notice variant="info" role="status"
        >Event history is catching up. Some recent events aren't shown yet.</Notice
      >
    {:else if diagnosticsError}
      <Notice variant="info" role="status"
        >It isn't known whether event history is complete: {diagnosticsError}</Notice
      >
    {/if}

    {#if view === "overview"}
      <div class="events-overview">
        <Panel title="Activity">
          {#snippet actions()}
            <div class="trellis-segment" role="group" aria-label="Measure">
              {#each measures as option (option.value)}
                <button
                  type="button"
                  class:active={measure === option.value}
                  aria-pressed={measure === option.value}
                  onclick={() => {
                    measure = option.value;
                  }}>{option.label}</button
                >
              {/each}
            </div>
          {/snippet}
          {#if !metricsReady}
            <p class="py-10 text-center text-sm text-base-content/60">
              {visibleMetricsState === "pending"
                ? "Loading…"
                : `Activity can't be shown: ${metricsError ?? "not allowed"}`}
            </p>
          {:else if chartPoints.every((point) => point.value === 0)}
            <p class="py-10 text-center text-sm text-base-content/60">
              {measure === "problems"
                ? "Every event in this period was verified."
                : "No events in this period."}
            </p>
          {:else}
            <ColumnChart points={chartPoints} unit={measureOption.unit} />
          {/if}
        </Panel>
        <Panel title="In this period">
          {#if !metricsReady}
            <p class="text-sm text-base-content/60">
              {visibleMetricsState === "pending"
                ? "Loading…"
                : "Not available."}
            </p>
          {:else}
            <dl class="figures">
              {#each figures as figure (figure.label)}
                <div>
                  <dt>{figure.label}</dt>
                  <dd>{figure.value}</dd>
                  {#if figure.detail}<small>{figure.detail}</small>{/if}
                </div>
              {/each}
            </dl>
          {/if}
        </Panel>
      </div>

      <div class="events-pair">
        <Panel title="Event types">
          {#if !metricsReady}
            <p class="text-sm text-base-content/60">
              {visibleMetricsState === "pending"
                ? "Loading…"
                : "Not available."}
            </p>
          {:else}
            <p class="mb-2 text-sm text-base-content/60">
              Choose one to see its events.
            </p>
            <div class="event-types">
              {#each shownEventTypes as eventType (`${eventType.ownerContractId}:${eventType.ownerEventName}`)}
                <button
                  type="button"
                  title="Show these events"
                  onclick={() => openEventType(eventType)}
                >
                  <span
                    ><strong>{sentenceName(eventType.ownerEventName)}</strong
                    ><small>{apiLabel(eventType.ownerContractId)}</small></span
                  >
                  <b
                    >{eventType.count.toLocaleString()}
                    <small>{shareLabel(eventType.count)}</small></b
                  >
                  <i style={`--width: ${share(eventType.count) * 100}%`}></i>
                </button>
              {:else}
                <p class="text-sm text-base-content/60">
                  No events in this period.
                </p>
              {/each}
            </div>
            {#if eventTypesByCount.length > eventTypeLimit}
              <button
                type="button"
                class="btn btn-ghost btn-xs mt-2"
                onclick={() => {
                  showAllEventTypes = !showAllEventTypes;
                }}
                >{showAllEventTypes
                  ? "Show fewer"
                  : `Show all ${eventTypesByCount.length}`}</button
              >
            {/if}
          {/if}
        </Panel>
        <Panel title="Checks">
          {#if !metricsReady}
            <p class="text-sm text-base-content/60">
              {visibleMetricsState === "pending"
                ? "Loading…"
                : "Not available."}
            </p>
          {:else}
            <p class="mb-2 text-sm text-base-content/60">
              Whether each event came from a sender allowed to publish it, as a
              type an API declares.
            </p>
            <div class="event-types checks">
              {#each checkRows as row (row.focus)}
                <button
                  type="button"
                  title="Show these events"
                  onclick={() => openFocus(row.focus)}
                >
                  <span
                    ><strong>{row.label}</strong><small>{row.detail}</small
                    ></span
                  >
                  <b
                    >{row.count.toLocaleString()}
                    <small>{shareLabel(row.count)}</small></b
                  >
                  <i
                    class:problem={row.problem}
                    style={`--width: ${share(row.count) * 100}%`}
                  ></i>
                </button>
              {/each}
            </div>
            {#if problemCounts.length === 0 && metrics && metrics.summary.total > 0n}
              <p class="mt-3 text-sm text-base-content/70">
                Every event came from a known sender and matched a known event
                type.
              </p>
            {/if}
          {/if}
        </Panel>
      </div>

      <div class="events-pair">
        <Panel title="Delivery to services" class="consumer-health min-w-0">
          {#snippet actions()}
            {#if attentionConsumersOnly}
              <button
                type="button"
                class="btn btn-ghost btn-xs"
                onclick={() => {
                  attentionConsumersOnly = false;
                  void consumerPages.reload();
                }}>Show all</button
              >
            {/if}
          {/snippet}
          {#if consumerPages.state === "unavailable"}
            <Notice variant="warning" role="status"
              >Delivery status can't be shown: {consumerPages.error}</Notice
            >
          {:else if consumerPages.state === "pending"}
            <p class="py-6 text-center text-sm text-base-content/60">
              Loading…
            </p>
          {:else if displayedConsumers.length === 0 && !consumerPages.hasMore}
            <EmptyState
              title={attentionConsumersOnly
                ? "Every service is caught up"
                : "No services receive events"}
              description={attentionConsumersOnly
                ? "Nothing is waiting for delivery."
                : "Services that listen for events appear here."}
            />
          {:else}
            <ul class="service-list">
              {#each displayedConsumers as consumer (`${consumer.stream}:${consumer.consumerName}`)}
                {@const status = deliveryStatus(consumer.status)}
                {@const selected =
                  selectedConsumer?.resourceId === consumer.resourceId}
                <li class:selected>
                  <button
                    type="button"
                    class="service-row"
                    aria-pressed={selected}
                    onclick={() => selectConsumer(consumer)}
                  >
                    <span class="min-w-0">
                      <span class="block truncate font-medium"
                        >{consumerName(consumer)}</span
                      >
                      <span class="block truncate text-xs text-base-content/60"
                        >{consumerSummary(consumer)}</span
                      >
                    </span>
                    <StatusBadge label={status.label} status={status.tone} />
                  </button>
                  {#if selected}
                    <div class="service-detail">
                      <p>{deliveryExplanation(consumer)}</p>
                      <dl>
                        <div>
                          <dt>Waiting</dt>
                          <dd>{consumer.pending.toLocaleString()}</dd>
                        </div>
                        <div>
                          <dt>In progress</dt>
                          <dd>{consumer.ackPending.toLocaleString()}</dd>
                        </div>
                        <div>
                          <dt>Sent again</dt>
                          <dd>
                            {(consumer.redelivered ?? 0).toLocaleString()}
                          </dd>
                        </div>
                        <div>
                          <dt>Oldest waiting</dt>
                          <dd>
                            {consumer.oldestPendingAt
                              ? ageLabel(consumer.oldestPendingAt)
                              : "—"}
                          </dd>
                        </div>
                      </dl>
                    </div>
                  {/if}
                </li>
              {/each}
            </ul>
          {/if}
          {#if consumerPages.state === "ready"}{@render showMore(
              consumerPages,
              "Show more services",
            )}{/if}
        </Panel>

        <div id="failed-deliveries">
          <Panel title="Failed deliveries">
            {#snippet actions()}
              {#if selectedConsumer}
                <button
                  type="button"
                  class="trellis-chip"
                  onclick={() => selectConsumer(null)}
                  >For {consumerName(selectedConsumer)}
                  <span aria-hidden="true">×</span><span class="sr-only"
                    >Show all services</span
                  ></button
                >
              {/if}
            {/snippet}
            {#if deadLetterActionError}<Notice variant="error" class="mb-3"
                >{deadLetterActionError}</Notice
              >{/if}
            {#if deadLetterPages.state === "unavailable"}
              <Notice variant="warning" role="status"
                >Failed deliveries can't be shown: {deadLetterPages.error}</Notice
              >
            {:else if deadLetterPages.state === "pending"}
              <p class="py-6 text-center text-sm text-base-content/60">
                Loading…
              </p>
            {:else if deadLetters.length === 0}
              <EmptyState
                title="No failed deliveries"
                description={selectedConsumer
                  ? "Everything sent to this service was delivered."
                  : "When a service keeps failing to handle an event, it waits here for you to retry or dismiss it."}
              />
            {:else}
              <ul class="failure-list">
                {#each deadLetters as deadLetter (deadLetter.deadLetterId)}
                  {@const open = openDeadLetter === deadLetter.deadLetterId}
                  <li data-dead-letter={deadLetter.deadLetterId}>
                    <div class="failure-row">
                      <button
                        type="button"
                        class="failure-main"
                        aria-expanded={open}
                        onclick={() => void toggleDeadLetter(deadLetter)}
                      >
                        <span class="font-medium"
                          >{deadLetterService(deadLetter)}</span
                        >
                        <span class="block text-sm text-error"
                          >{errorText(deadLetter.lastError) ??
                            "The service didn't finish handling this event."}</span
                        >
                        <span class="block text-xs text-base-content/60"
                          >Tried {deadLetter.deliveries}
                          {deadLetter.deliveries === 1 ? "time" : "times"} · last
                          {ageLabel(deadLetter.updatedAt)} ago{deadLetter.state ===
                          "dead"
                            ? ""
                            : " · retry in progress"}</span
                        >
                      </button>
                      {#if deadLetter.state === "dead"}
                        <span class="flex shrink-0 gap-2">
                          <button
                            class="btn btn-outline btn-sm"
                            disabled={deadLetterBusy ===
                              deadLetter.deadLetterId}
                            onclick={() =>
                              changeDeadLetter(deadLetter, "replay")}
                            >Retry</button
                          >
                          <button
                            class="btn btn-ghost btn-sm text-error"
                            disabled={deadLetterBusy ===
                              deadLetter.deadLetterId}
                            onclick={() =>
                              changeDeadLetter(deadLetter, "dismiss")}
                            >Dismiss</button
                          >
                        </span>
                      {/if}
                    </div>
                    {#if deadLetterError[deadLetter.deadLetterId]}<p
                        class="mt-2 text-sm text-error"
                      >
                        {deadLetterError[deadLetter.deadLetterId]}
                      </p>{/if}
                    {#if open}
                      <div class="failure-detail">
                        {#if !deadLetterDetail}
                          {#if !deadLetterError[deadLetter.deadLetterId]}<p
                              class="text-sm text-base-content/60"
                            >
                              Loading…
                            </p>{/if}
                        {:else}
                          {@const data = decodeData(
                            deadLetterDetail.originalPayload,
                          )}
                          <dl class="fact-list">
                            <div>
                              <dt>Event</dt>
                              <dd>
                                {sentenceName(
                                  subjectEventName(
                                    deadLetterDetail.originalSubject,
                                  ),
                                )}
                              </dd>
                            </div>
                            <div>
                              <dt>Published</dt>
                              <dd>
                                {formatDate(
                                  deadLetterDetail.originalPublishedAt,
                                )}
                              </dd>
                            </div>
                          </dl>
                          <div class="mt-3">
                            {#if data?.kind === "value"}<DataPanel
                                value={data.value}
                              />
                            {:else}
                              <h3 class="text-sm font-semibold">Data</h3>
                              {#if data?.kind === "text"}<p
                                  class="text-sm whitespace-pre-wrap"
                                >
                                  {data.text}
                                </p>
                              {:else}<p class="text-sm text-base-content/60">
                                  This event's data isn't readable text ({data?.kind ===
                                  "bytes"
                                    ? formatBytes(data.size)
                                    : "empty"}).
                                </p>{/if}
                            {/if}
                          </div>
                        {/if}
                      </div>
                    {/if}
                  </li>
                {/each}
              </ul>
            {/if}
            {#if deadLetterPages.state === "ready"}{@render showMore(
                deadLetterPages,
                "Show more failed deliveries",
              )}{/if}
          </Panel>
        </div>
      </div>
    {:else}
      <div id="recent-events">
        <Panel title={focusTitle(focus)}>
          {#snippet actions()}
            <div class="flex flex-wrap items-center gap-2">
              <div
                class="trellis-segment"
                role="group"
                aria-label="Which events"
              >
                {#each listTabs as tab (tab.value)}
                  <button
                    type="button"
                    class:active={focus === tab.value}
                    aria-pressed={focus === tab.value}
                    onclick={() => selectFocus(tab.value)}>{tab.label}</button
                  >
                {/each}
              </div>
              <div class="trellis-segment" role="group" aria-label="Scope">
                {#each [["all", "All"], ["domain", workspaceLabel], ["system", "System"]] as const as [val, label] (val)}
                  <button
                    type="button"
                    class:active={scopeFilter === val}
                    aria-pressed={scopeFilter === val}
                    onclick={() => (scopeFilter = val)}>{label}</button
                  >
                {/each}
              </div>
              {#if eventTypesByCount.length > 0}
                <label class="select select-sm w-52">
                  <span class="sr-only">Event type</span>
                  <select
                    value={selectedEventType
                      ? eventTypeKey(selectedEventType)
                      : ""}
                    onchange={(event) =>
                      chooseEventType(event.currentTarget.value)}
                  >
                    <option value="">Every event type</option>
                    {#each eventTypesByCount as eventType (eventTypeKey(eventType))}
                      <option value={eventTypeKey(eventType)}
                        >{sentenceName(eventType.ownerEventName)} · {apiLabel(
                          eventType.ownerContractId,
                        )}</option
                      >
                    {/each}
                  </select>
                </label>
              {/if}
              <label class="input input-sm w-56">
                <span class="sr-only">Search events</span>
                <input
                  type="search"
                  placeholder="Search events"
                  bind:value={searchText}
                  onchange={resetAndLoad}
                />
              </label>
            </div>
          {/snippet}
          {#if focus !== "all" && focus !== "largest" && problemCounts.length > 0}
            <div class="chip-row" aria-label="Kinds of problem">
              {#each problemCounts as problem (problem.focus)}
                <button
                  type="button"
                  class="trellis-chip"
                  class:active={focus === problem.focus}
                  aria-pressed={focus === problem.focus}
                  onclick={() =>
                    selectFocus(
                      focus === problem.focus ? "exceptions" : problem.focus,
                    )}
                  >{problem.label}
                  <b>{problem.count.toLocaleString()}</b></button
                >
              {/each}
            </div>
          {/if}
          {#if selectedEventType || ownerContractId || publisherDeploymentId || searchText}
            <div class="chip-row" aria-label="Active filter">
              {#if selectedEventType}<button
                  type="button"
                  class="trellis-chip active"
                  onclick={() => {
                    selectedEventType = null;
                    resetAndLoad();
                  }}
                  >{sentenceName(selectedEventType.ownerEventName)}
                  <span aria-hidden="true">×</span></button
                >{/if}
              {#if ownerContractId}<button
                  type="button"
                  class="trellis-chip active"
                  onclick={() => {
                    ownerContractId = "";
                    resetAndLoad();
                  }}
                  >{apiLabel(ownerContractId)}
                  <span aria-hidden="true">×</span></button
                >{/if}
              {#if publisherDeploymentId}<button
                  type="button"
                  class="trellis-chip active"
                  onclick={() => {
                    publisherDeploymentId = "";
                    resetAndLoad();
                  }}
                  >From {names.deployment(publisherDeploymentId) ??
                    "one service"} <span aria-hidden="true">×</span></button
                >{/if}
              <button
                type="button"
                class="btn btn-ghost btn-xs"
                onclick={clearEventFilters}>Clear filter</button
              >
            </div>
          {/if}
          {#if visibleRows.length === 0}
            <EmptyState
              title={focus === "exceptions"
                ? "Every event was verified"
                : "No events match"}
              description={focus === "exceptions"
                ? "Events that can't be traced to a trusted sender show up here."
                : "Try another filter or a longer time range."}
            />
          {:else}
            <DataTable>
              <thead
                ><tr
                  ><th class="w-6"><span class="sr-only">Details</span></th><th
                    class="hidden sm:table-cell">When</th
                  ><th class="trellis-primary">Event</th><th
                    class="hidden sm:table-cell">From</th
                  ><th><span class="max-sm:sr-only">Check</span></th><th
                    class="hidden text-right lg:table-cell">Size</th
                  ></tr
                ></thead
              >
              <tbody>
                {#each visibleRows as row (`${row.streamSequence}:${row.eventId}`)}
                  {@const check = eventCheckLabel(
                    row.verificationStatus,
                    row.resolution,
                  )}
                  {@const open = openEventKey === eventKey(row)}
                  <tr
                    class="event-row"
                    class:row-selected={open}
                    data-event-type={`${row.ownerContractId ?? ""} / ${row.ownerEventName ?? ""}`}
                    data-publisher={row.publisherDeploymentId}
                    onclick={() => {
                      void toggleEvent(row);
                    }}
                  >
                    <td
                      ><Icon
                        name={open ? "chevronDown" : "chevronRight"}
                        size={14}
                        class="text-base-content/50"
                      /></td
                    >
                    <td class="hidden whitespace-nowrap text-sm sm:table-cell"
                      >{formatDate(row.eventTime)}</td
                    >
                    <td class="trellis-primary min-w-0">
                      <button
                        type="button"
                        class="link link-hover block max-w-sm truncate text-left font-medium"
                        aria-expanded={open}
                        onclick={(event) => {
                          event.stopPropagation();
                          void toggleEvent(row);
                        }}>{eventLabel(row)}</button
                      >
                      <span class="block text-xs text-base-content/60"
                        >{apiLabel(row.ownerContractId)}</span
                      >
                      <span class="block text-xs text-base-content/60 sm:hidden"
                        >{formatDate(row.eventTime)} · {publisherLabel(
                          row,
                        )}</span
                      >
                    </td>
                    <td class="hidden text-sm sm:table-cell">
                      {#if row.publisherDeploymentId}<button
                          type="button"
                          class="link link-hover text-left"
                          title="Show only events from this sender"
                          onclick={(event) => {
                            event.stopPropagation();
                            selectPublisher(row.publisherDeploymentId);
                          }}>{publisherLabel(row)}</button
                        >{:else}{publisherLabel(row)}{/if}
                    </td>
                    <td
                      ><StatusBadge
                        compact
                        label={check.label}
                        status={check.ok
                          ? "healthy"
                          : row.resolution === "resolved"
                            ? "degraded"
                            : "unhealthy"}
                      /></td
                    >
                    <td
                      class="hidden text-right text-sm tabular-nums lg:table-cell"
                      >{formatBytes(boundedNumber(row.payloadSizeBytes))}</td
                    >
                  </tr>
                  {#if open}
                    <tr class="event-detail-row">
                      <td colspan="6">
                        {#if detailLoading}
                          <LoadingState label="Loading event" />
                        {:else if selectedEvent}
                          {@render eventDetail(selectedEvent)}
                        {/if}
                      </td>
                    </tr>
                  {/if}
                {/each}
              </tbody>
            </DataTable>
            {#if cursorBackStack.length > 0 || nextCursor}
              <nav
                class="flex items-center justify-end gap-3 text-sm text-base-content/70"
                aria-label="Event pages"
              >
                <button
                  class="btn btn-outline btn-xs"
                  onclick={goPrevious}
                  disabled={cursorBackStack.length === 0}>Previous</button
                >
                <span>Page {cursorBackStack.length + 1}</span>
                <button
                  class="btn btn-outline btn-xs"
                  onclick={goNext}
                  disabled={!nextCursor}>Next</button
                >
              </nav>
            {/if}
          {/if}
        </Panel>
      </div>
    {/if}
  {/if}
  <ConfirmationModal bind:this={confirmationModal} />
</section>

<style>
  .events-page {
    display: grid;
    gap: 1.25rem;
    grid-template-columns: minmax(0, 1fr);
  }
  .events-views {
    justify-self: start;
  }
  .events-overview {
    display: grid;
    gap: 1.25rem;
    grid-template-columns: minmax(0, 2fr) minmax(16rem, 1fr);
    align-items: stretch;
  }
  .events-pair {
    display: grid;
    gap: 1.25rem;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    align-items: start;
  }
  .figures {
    display: grid;
    gap: 1.25rem 1rem;
    grid-template-columns: repeat(auto-fill, minmax(9rem, 1fr));
  }
  .figures dt {
    color: color-mix(in oklab, var(--color-base-content) 60%, transparent);
    font-size: 0.8125rem;
  }
  .figures dd {
    font-size: 1.25rem;
    font-variant-numeric: tabular-nums;
    font-weight: 600;
    line-height: 1.3;
  }
  .figures small {
    color: color-mix(in oklab, var(--color-base-content) 60%, transparent);
    display: block;
    font-size: 0.75rem;
  }
  .row-selected {
    background: color-mix(
      in oklab,
      var(--color-primary) 8%,
      var(--color-base-100)
    );
  }
  .service-list {
    display: grid;
  }
  .service-list > li {
    border-top: 1px solid var(--color-base-300);
  }
  .service-list > li:first-child {
    border-top: 0;
  }
  .service-row {
    align-items: center;
    background: transparent;
    border: 0;
    cursor: pointer;
    display: flex;
    gap: 1rem;
    justify-content: space-between;
    padding: 0.75rem 0.25rem;
    text-align: left;
    width: 100%;
  }
  .service-row:hover {
    background: color-mix(in oklab, var(--color-base-200) 60%, transparent);
  }
  .service-list > li.selected .service-row {
    background: color-mix(in oklab, var(--color-primary) 7%, transparent);
  }
  .service-detail {
    font-size: 0.875rem;
    padding: 0.25rem 0.25rem 0.9rem;
  }
  .service-detail p {
    color: color-mix(in oklab, var(--color-base-content) 75%, transparent);
  }
  .service-detail dl {
    display: grid;
    gap: 0.5rem;
    grid-template-columns: repeat(auto-fit, minmax(7rem, 1fr));
    margin-top: 0.6rem;
  }
  .service-detail dt,
  .fact-list dt {
    color: color-mix(in oklab, var(--color-base-content) 60%, transparent);
    font-size: 0.8125rem;
  }
  .service-detail dd {
    font-size: 1rem;
    font-weight: 600;
    font-variant-numeric: tabular-nums;
  }
  .fact-list {
    display: grid;
    gap: 0.75rem 1.5rem;
    grid-template-columns: repeat(auto-fit, minmax(11rem, 1fr));
  }
  .fact-list dd {
    font-size: 0.9rem;
    overflow-wrap: anywhere;
  }
  .failure-list {
    display: grid;
  }
  .failure-list > li {
    border-top: 1px solid var(--color-base-300);
    padding: 0.85rem 0;
  }
  .failure-list > li:first-child {
    border-top: 0;
    padding-top: 0;
  }
  .failure-row {
    align-items: center;
    display: flex;
    gap: 1rem;
    justify-content: space-between;
  }
  .failure-main {
    background: transparent;
    border: 0;
    cursor: pointer;
    min-width: 0;
    padding: 0;
    text-align: left;
  }
  .failure-main:hover > span:first-child {
    text-decoration: underline;
  }
  .failure-detail {
    background: color-mix(in oklab, var(--color-base-200) 55%, transparent);
    border-radius: var(--radius-field);
    margin-top: 0.75rem;
    padding: 0.9rem 1rem;
  }
  .chip-row {
    align-items: center;
    display: flex;
    flex-wrap: wrap;
    gap: 0.4rem;
    margin-bottom: 0.75rem;
  }
  .event-row {
    cursor: pointer;
  }
  .event-row:hover {
    background: color-mix(in oklab, var(--color-base-200) 55%, transparent);
  }
  .event-detail-row > td {
    background: color-mix(in oklab, var(--color-base-200) 45%, transparent);
    padding: 1rem 1.25rem 1.25rem;
  }
  .event-types {
    display: grid;
    gap: 0.35rem;
    min-width: 0;
  }
  .event-types button {
    background: transparent;
    border: 0;
    border-radius: 0.5rem;
    cursor: pointer;
    display: grid;
    gap: 0.2rem 0.5rem;
    grid-template-columns: minmax(0, 1fr) auto;
    margin: 0 -0.35rem;
    padding: 0.4rem 0.35rem;
    text-align: left;
    width: calc(100% + 0.7rem);
  }
  .event-types button:hover {
    background: color-mix(in oklab, var(--color-base-200) 72%, transparent);
  }
  .event-types button span {
    min-width: 0;
  }
  .event-types button strong,
  .event-types button small {
    display: block;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }
  .event-types button strong {
    font-size: 0.875rem;
    font-weight: 500;
  }
  .event-types button small {
    color: color-mix(in oklab, var(--color-base-content) 60%, transparent);
    font-size: 0.75rem;
  }
  .event-types button b {
    font-size: 0.875rem;
    font-variant-numeric: tabular-nums;
    font-weight: 600;
    text-align: right;
  }
  .event-types button b small {
    color: color-mix(in oklab, var(--color-base-content) 55%, transparent);
    display: inline;
    font-weight: 400;
    margin-left: 0.25rem;
  }
  .event-types button i.problem {
    background: color-mix(
      in oklab,
      var(--color-warning) 70%,
      var(--color-base-300)
    );
  }
  .event-types button i {
    background: color-mix(
      in oklab,
      var(--color-primary) 55%,
      var(--color-base-300)
    );
    border-radius: 999px;
    grid-column: 1 / -1;
    height: 0.25rem;
    width: var(--width);
  }

  @media (max-width: 75rem) {
    .events-overview,
    .events-pair {
      grid-template-columns: minmax(0, 1fr);
    }
  }
</style>
