<script lang="ts">
  import { untrack } from "svelte";
  import type { apis } from "$lib/trellis-apis";
  import { getTrellis } from "$lib/trellis";
  import { getConsoleAuthority } from "$lib/console/authority.svelte.ts";
  import { canPerform } from "$lib/console/operations.ts";
  import { projectConsoleError } from "$lib/console/display_value.ts";
  import { classifyScope, inferWorkspaceLabel } from "$lib/console/scope.ts";
  import { resolve } from "$lib/console_paths";
  import Icon from "$lib/components/Icon.svelte";
  import LoadingState from "$lib/components/LoadingState.svelte";
  import NotAllowed from "$lib/components/NotAllowed.svelte";
  import Notice from "$lib/components/Notice.svelte";
  import PageToolbar from "$lib/components/PageToolbar.svelte";
  import { boundedNumber, formatDate } from "$lib/format";

  type Report = apis.auth.RuntimeDiagnosticsOutput;
  type Usage = NonNullable<NonNullable<Report["jetstream"]>["storage"]>;
  type Section = { status: string; findings: Report["server"]["findings"] };

  const trellis = getTrellis();
  const authority = getConsoleAuthority();
  let report = $state.raw<Report | null>(null);
  let loading = $state(true);
  let error = $state<string | null>(null);
  const authorityState = $derived(authority.state);
  const canRead = $derived(
    canPerform(authority.authority, "runtimeDiagnostics"),
  );

  const STATUS = {
    ok: { label: "OK", icon: "check", tone: "text-success" },
    warning: { label: "Warning", icon: "alert", tone: "text-warning" },
    problem: { label: "Problem", icon: "close", tone: "text-error" },
  } as const;

  function status(value: string) {
    return value === "ok" || value === "warning" || value === "problem"
      ? STATUS[value]
      : { label: value, icon: "minus" as const, tone: "text-base-content/60" };
  }

  function bytes(value: bigint): string {
    const count = boundedNumber(value);
    const units = ["B", "KiB", "MiB", "GiB", "TiB"];
    let scaled = count;
    let unit = 0;
    while (scaled >= 1024 && unit < units.length - 1) {
      scaled /= 1024;
      unit += 1;
    }
    return unit === 0 ? `${count} B` : `${scaled.toFixed(1)} ${units[unit]}`;
  }

  function usage(value: Usage | undefined): string | undefined {
    if (!value) return undefined;
    const limit =
      value.limit === undefined ? "no limit" : `of ${bytes(value.limit)}`;
    return `${bytes(value.used)} used, ${bytes(value.reserved)} reserved ${limit}`;
  }

  /**
   * Who serves HTTPS when no certificate is listed. A TLS listener whose
   * certificate couldn't be read still serves TLS; its finding says why.
   */
  function servedBy(certificates: Report["certificates"]): string {
    switch (certificates.transport) {
      case "proxy":
        return "The proxy in front of Trellis";
      case "loopbackDevelopment":
        return "None: plain HTTP on this computer only";
      case "tls":
        return certificates.findings.length > 0
          ? "Trellis, with a certificate that couldn't be read"
          : "Trellis";
      default:
        return certificates.transport;
    }
  }

  function uptime(seconds: bigint): string {
    const total = boundedNumber(seconds);
    const days = Math.floor(total / 86_400);
    const hours = Math.floor((total % 86_400) / 3_600);
    const minutes = Math.floor((total % 3_600) / 60);
    if (days > 0) return `${days} d ${hours} h`;
    if (hours > 0) return `${hours} h ${minutes} min`;
    return `${minutes} min`;
  }

  const STATES: Record<string, string> = {
    healthy: "Healthy",
    degraded: "Degraded",
    unhealthy: "Unhealthy",
    unresponsive: "Not responding",
    offline: "Offline",
    starting: "Starting",
    waitingForSettings: "Waiting for settings",
    waitingForApproval: "Waiting for approval",
    unknown: "Unknown",
  };

  function usagePercent(value: Usage | undefined): number | null {
    if (!value || value.limit === undefined || value.limit === 0n) return null;
    const used = boundedNumber(value.used);
    const limit = boundedNumber(value.limit);
    if (limit <= 0) return null;
    return Math.min(100, Math.max(0, Math.round((used / limit) * 100)));
  }

  function diskPercent(
    disk: Report["disk"] | undefined,
  ): { usedPct: number; usedBytes: bigint } | null {
    if (
      !disk ||
      disk.free === undefined ||
      disk.total === undefined ||
      disk.total === 0n
    ) {
      return null;
    }
    const usedBytes = disk.total > disk.free ? disk.total - disk.free : 0n;
    const usedPct = Math.min(
      100,
      Math.max(
        0,
        Math.round(
          (boundedNumber(usedBytes) / boundedNumber(disk.total)) * 100,
        ),
      ),
    );
    return { usedPct, usedBytes };
  }

  function deploymentHealthTone(
    instances: Report["health"]["deployments"][number]["instances"],
  ): "success" | "warning" | "error" | "neutral" {
    if (instances.length === 0) return "neutral";
    if (instances.every((i) => i.state === "healthy")) return "success";
    if (
      instances.some(
        (i) => i.state === "unhealthy" || i.state === "unresponsive",
      )
    ) {
      return "error";
    }
    return "warning";
  }

  const splitDeployments = $derived.by(() => {
    const all = report?.health.deployments ?? [];
    const domain = all.filter((d) => classifyScope(d.title) === "domain");
    const system = all.filter((d) => classifyScope(d.title) === "system");
    const workspaceLabel = inferWorkspaceLabel(
      domain.map((d) => d.title),
      "Workspace",
    );
    const healthyCount = all.filter(
      (d) =>
        d.instances.length > 0 &&
        d.instances.every((i) => i.state === "healthy"),
    ).length;
    return { all, domain, system, workspaceLabel, healthyCount };
  });
  /** Titles more than one deployment has, whose rows also show the ID. */
  const sharedTitles = $derived.by(() => {
    const seen = new Set<string>();
    const shared = new Set<string>();
    for (const { title } of report?.health.deployments ?? []) {
      if (seen.has(title)) shared.add(title);
      seen.add(title);
    }
    return shared;
  });

  async function load(): Promise<void> {
    loading = true;
    error = null;
    try {
      report = await trellis
        .runtimeDiagnostics({}, { timeout: 20_000 })
        .orThrow();
    } catch (cause) {
      error = projectConsoleError(cause).message;
    } finally {
      loading = false;
    }
  }

  $effect(() => {
    const ready = authorityState === "ready";
    const permitted = canRead;
    untrack(() => {
      if (!ready) {
        loading = authorityState === "checking";
        return;
      }
      if (!permitted) {
        loading = false;
        return;
      }
      void load();
    });
  });
</script>

{#snippet heading(title: string, section: Section)}
  {@const view = status(section.status)}
  <div class="flex items-center justify-between gap-3 p-4 pb-2">
    <h2 class="text-base font-semibold">{title}</h2>
    <span
      class={[
        "inline-flex items-center gap-1.5 text-sm font-medium",
        view.tone,
      ]}><Icon name={view.icon} size={16} />{view.label}</span
    >
  </div>
  {#if section.findings.length > 0}
    <ul class="space-y-2 px-4 pb-3">
      {#each section.findings as finding, index (index)}
        <li>
          <Notice variant={finding.status === "problem" ? "error" : "warning"}
            >{finding.message}</Notice
          >
        </li>
      {/each}
    </ul>
  {/if}
{/snippet}

{#snippet fields(rows: [string, string | undefined][])}
  <dl class="grid gap-x-6 gap-y-2 px-4 pb-4 text-sm sm:grid-cols-[auto_1fr]">
    {#each rows.filter(([, value]) => value !== undefined && value !== "") as [label, value] (label)}
      <dt class="text-base-content/60">{label}</dt>
      <dd class="min-w-0 break-words">{value}</dd>
    {/each}
  </dl>
{/snippet}

<section class="space-y-4">
  <PageToolbar
    title="Diagnostics"
    description="What needs attention in this Trellis, in one place."
  >
    {#snippet actions()}
      {#if canRead}
        <button
          type="button"
          class="btn btn-outline btn-sm"
          disabled={loading}
          onclick={() => void load()}
          ><Icon name="refresh" size={16} />Check again</button
        >
      {/if}
    {/snippet}
  </PageToolbar>

  {#if authorityState === "ready" && !canRead}
    <NotAllowed what="diagnostics" />
  {:else if loading && !report}
    <LoadingState label="Checking Trellis" />
  {:else if error}
    <Notice variant="error" role="alert">{error}</Notice>
  {:else if report}
    {@const overall = status(report.status)}
    {@const jsStoragePct = usagePercent(report.jetstream?.storage)}
    {@const jsMemoryPct = usagePercent(report.jetstream?.memory)}
    {@const diskInfo = diskPercent(report.disk)}
    {@const healthyPct =
      splitDeployments.all.length > 0
        ? Math.round(
            (splitDeployments.healthyCount / splitDeployments.all.length) * 100,
          )
        : 100}
    <div
      class="trellis-section flex flex-wrap items-center justify-between gap-3 p-4"
      data-testid="diagnostics-status"
    >
      <div class="flex items-center gap-3">
        <span class={overall.tone}><Icon name={overall.icon} size={20} /></span>
        <p class="text-sm">
          {#if report.status === "ok"}
            Everything looks fine.
          {:else if report.status === "warning"}
            Some things need a look.
          {:else}
            Some things need fixing.
          {/if}
          <span class="text-base-content/60"
            >Checked {formatDate(report.asOf)}.</span
          >
        </p>
      </div>
      <span class="text-xs tabular-nums text-base-content/60">
        Uptime {uptime(report.server.uptimeSeconds)} · v{report.server.version}
      </span>
    </div>

    <div class="grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
      <div class="trellis-section p-4">
        <p class="trellis-eyebrow">Services healthy</p>
        <p class="mt-1 text-2xl font-semibold tabular-nums">
          {splitDeployments.healthyCount}<span
            class="text-sm font-normal text-base-content/55"
          >
            / {splitDeployments.all.length}</span
          >
        </p>
        <progress
          class={[
            "progress mt-2 h-1.5 w-full",
            healthyPct === 100
              ? "progress-success"
              : healthyPct >= 50
                ? "progress-warning"
                : "progress-error",
          ]}
          value={healthyPct}
          max="100"
        ></progress>
        <p class="mt-1 text-xs text-base-content/60">
          {splitDeployments.domain.length}
          {splitDeployments.workspaceLabel} · {splitDeployments.system.length} System
        </p>
      </div>

      <div class="trellis-section p-4">
        <p class="trellis-eyebrow">JetStream storage</p>
        {#if report.jetstream?.storage}
          <p class="mt-1 text-2xl font-semibold tabular-nums">
            {bytes(report.jetstream.storage.used)}
          </p>
          {#if jsStoragePct !== null}
            <progress
              class={[
                "progress mt-2 h-1.5 w-full",
                jsStoragePct >= 85
                  ? "progress-error"
                  : jsStoragePct >= 70
                    ? "progress-warning"
                    : "progress-primary",
              ]}
              value={jsStoragePct}
              max="100"
            ></progress>
            <p class="mt-1 text-xs text-base-content/60 tabular-nums">
              {jsStoragePct}% of {bytes(report.jetstream.storage.limit!)}
            </p>
          {:else}
            <p class="mt-2 text-xs text-base-content/60">
              {bytes(report.jetstream.storage.reserved)} reserved · no limit
            </p>
          {/if}
        {:else}
          <p class="mt-1 text-sm text-base-content/60">Not reported</p>
        {/if}
      </div>

      <div class="trellis-section p-4">
        <p class="trellis-eyebrow">Disk utilization</p>
        {#if report.disk && diskInfo && report.disk.free !== undefined && report.disk.total !== undefined}
          <p class="mt-1 text-2xl font-semibold tabular-nums">
            {diskInfo.usedPct}%
          </p>
          <progress
            class={[
              "progress mt-2 h-1.5 w-full",
              diskInfo.usedPct >= 85
                ? "progress-error"
                : diskInfo.usedPct >= 70
                  ? "progress-warning"
                  : "progress-primary",
            ]}
            value={diskInfo.usedPct}
            max="100"
          ></progress>
          <p class="mt-1 text-xs text-base-content/60 tabular-nums">
            {bytes(report.disk.free)} free of {bytes(report.disk.total)}
          </p>
        {:else}
          <p class="mt-1 text-sm text-base-content/60">Not reported</p>
        {/if}
      </div>

      <div class="trellis-section p-4">
        <p class="trellis-eyebrow">Failures & backlog</p>
        <p class="mt-1 text-2xl font-semibold tabular-nums">
          {report.failures.failures.length +
            report.work.stuckEnforcement.length}
        </p>
        <p class="mt-2 text-xs text-base-content/60 tabular-nums">
          {report.failures.failures.length} server {report.failures.failures
            .length === 1
            ? "failure"
            : "failures"} · {report.work.stuckEnforcement.length} stuck
        </p>
      </div>
    </div>

    <div class="trellis-section" data-testid="diagnostics-health">
      {@render heading("Health", report.health)}
      <div class="grid gap-4 px-4 pb-4 md:grid-cols-2">
        {#each [{ key: "domain", title: splitDeployments.workspaceLabel, items: splitDeployments.domain, badge: "Workspace" }, { key: "system", title: "Trellis System", items: splitDeployments.system, badge: "System" }] as group (group.key)}
          <div class="rounded-lg border border-base-300 bg-base-200/35 p-3">
            <div class="mb-2 flex items-center justify-between gap-2">
              <h3 class="text-sm font-semibold">{group.title}</h3>
              <span class="badge badge-ghost badge-xs">{group.badge}</span>
            </div>
            {#if group.items.length === 0}
              <p class="text-xs text-base-content/55">No services reported.</p>
            {:else}
              <ul class="divide-y divide-base-300/70 text-sm">
                {#each group.items as deployment (deployment.deploymentId)}
                  {@const tone = deploymentHealthTone(deployment.instances)}
                  {@const healthyInst = deployment.instances.filter(
                    (i) => i.state === "healthy",
                  ).length}
                  <li class="flex items-center justify-between gap-3 py-1.5">
                    <div class="min-w-0">
                      <a
                        class="truncate font-medium hover:underline"
                        href={resolve("/admin/services/[deploymentId]", {
                          deploymentId: deployment.deploymentId,
                        })}>{deployment.title}</a
                      >
                      {#if sharedTitles.has(deployment.title)}
                        <span class="trellis-identifier block text-xs"
                          >{deployment.deploymentId}</span
                        >
                      {/if}
                    </div>
                    <span
                      class="inline-flex shrink-0 items-center gap-1.5 text-xs text-base-content/75 tabular-nums"
                    >
                      <span
                        class={[
                          "h-2 w-2 rounded-full",
                          tone === "success"
                            ? "bg-success"
                            : tone === "error"
                              ? "bg-error"
                              : tone === "warning"
                                ? "bg-warning"
                                : "bg-base-content/35",
                        ]}
                      ></span>
                      {#if deployment.instances.length === 0}
                        No instances
                      {:else}
                        {healthyInst}/{deployment.instances.length}
                        {deployment.instances.length === 1
                          ? (STATES[deployment.instances[0].state] ??
                            deployment.instances[0].state)
                          : healthyInst === deployment.instances.length
                            ? "Healthy"
                            : "Degraded"}
                      {/if}
                    </span>
                  </li>
                {/each}
              </ul>
            {/if}
          </div>
        {/each}
      </div>
    </div>

    <div class="grid gap-4 lg:grid-cols-2">
      {#if report.jetstream}
        <div class="trellis-section" data-testid="diagnostics-jetstream">
          {@render heading("Message storage", report.jetstream)}
          <div class="space-y-3 px-4 pb-4 text-sm">
            {#if report.jetstream.storage}
              <div>
                <div class="flex items-center justify-between gap-2 text-xs">
                  <span class="font-medium text-base-content/75">Storage</span>
                  <span class="tabular-nums text-base-content/65"
                    >{usage(report.jetstream.storage)}</span
                  >
                </div>
                {#if jsStoragePct !== null}
                  <progress
                    class="progress progress-primary mt-1 h-2 w-full"
                    value={jsStoragePct}
                    max="100"
                  ></progress>
                {/if}
              </div>
            {/if}
            {#if report.jetstream.memory}
              <div>
                <div class="flex items-center justify-between gap-2 text-xs">
                  <span class="font-medium text-base-content/75">Memory</span>
                  <span class="tabular-nums text-base-content/65"
                    >{usage(report.jetstream.memory)}</span
                  >
                </div>
                {#if jsMemoryPct !== null}
                  <progress
                    class="progress progress-info mt-1 h-2 w-full"
                    value={jsMemoryPct}
                    max="100"
                  ></progress>
                {/if}
              </div>
            {/if}
            {#if report.jetstream.serverStorage || report.jetstream.serverMemory}
              <dl
                class="grid gap-x-4 gap-y-1 border-t border-base-300 pt-2 text-xs sm:grid-cols-[auto_1fr]"
              >
                {#if report.jetstream.serverStorage}
                  <dt class="text-base-content/60">Server storage</dt>
                  <dd class="tabular-nums">
                    {usage(report.jetstream.serverStorage)}
                  </dd>
                {/if}
                {#if report.jetstream.serverMemory}
                  <dt class="text-base-content/60">Server memory</dt>
                  <dd class="tabular-nums">
                    {usage(report.jetstream.serverMemory)}
                  </dd>
                {/if}
              </dl>
            {/if}
          </div>
        </div>
      {/if}

      {#if report.disk}
        <div class="trellis-section" data-testid="diagnostics-disk">
          {@render heading("Disk", report.disk)}
          <div class="space-y-3 px-4 pb-4 text-sm">
            {#if diskInfo && report.disk.free !== undefined && report.disk.total !== undefined}
              <div>
                <div class="flex items-center justify-between gap-2 text-xs">
                  <span class="font-medium text-base-content/75"
                    >Volume usage ({diskInfo.usedPct}%)</span
                  >
                  <span class="tabular-nums text-base-content/65"
                    >{bytes(diskInfo.usedBytes)} used · {bytes(
                      report.disk.free,
                    )} free</span
                  >
                </div>
                <progress
                  class={[
                    "progress mt-1 h-2 w-full",
                    diskInfo.usedPct >= 85
                      ? "progress-error"
                      : diskInfo.usedPct >= 70
                        ? "progress-warning"
                        : "progress-primary",
                  ]}
                  value={diskInfo.usedPct}
                  max="100"
                ></progress>
              </div>
            {/if}
            <dl class="grid gap-x-4 gap-y-1 text-xs sm:grid-cols-[auto_1fr]">
              <dt class="text-base-content/60">Folder</dt>
              <dd class="break-all font-mono">{report.disk.path}</dd>
            </dl>
          </div>
        </div>
      {/if}
    </div>

    <div class="grid gap-4 lg:grid-cols-2">
      <div class="trellis-section" data-testid="diagnostics-server">
        {@render heading("Server", report.server)}
        {@render fields([
          ["Version", report.server.version],
          ["Installation", report.server.installationId],
          ["Mode", report.server.mode],
          ["Running for", uptime(report.server.uptimeSeconds)],
        ])}
      </div>

      <div class="trellis-section" data-testid="diagnostics-certificates">
        {@render heading("Certificates", report.certificates)}
        {@render fields(
          report.certificates.certificates.length === 0
            ? [["Served by", servedBy(report.certificates)]]
            : report.certificates.certificates.map((certificate) => [
                certificate.role === "served" ? "Served" : "Issuing CA",
                `${certificate.subject}, expires ${formatDate(certificate.notAfter)}`,
              ]),
        )}
      </div>
    </div>

    <div class="trellis-section" data-testid="diagnostics-failures">
      {@render heading("Recent server failures", report.failures)}
      {#if report.failures.failures.length === 0}
        <p class="px-4 pb-4 text-sm text-base-content/60">
          None since the server started.
        </p>
      {:else}
        <ul class="space-y-2 px-4 pb-4 text-sm">
          {#each report.failures.failures as failure (failure.id)}
            <li class="min-w-0 break-words">
              <span class="text-base-content/60">{formatDate(failure.at)}</span>
              {failure.route ?? ""}
              {failure.code ? `· ${failure.code}` : ""}: {failure.error}
              <span
                class="trellis-identifier block text-xs text-base-content/60"
                >{failure.id}</span
              >
            </li>
          {/each}
        </ul>
      {/if}
    </div>

    <div class="trellis-section" data-testid="diagnostics-work">
      {@render heading("Background work", report.work)}
      {@render fields([
        [
          "Unfinished access changes",
          String(report.work.stuckEnforcement.length),
        ],
        ["Set aside", String(report.work.setAside.length)],
      ])}
      {#if report.work.stuckEnforcement.length > 0}
        <div class="mt-4 overflow-x-auto">
          <h3
            class="mb-2 text-xs font-medium uppercase tracking-wide text-base-content/60"
          >
            Unfinished access changes
          </h3>
          <table class="table table-xs">
            <thead>
              <tr>
                <th>Work ID</th>
                <th>Since</th>
                <th>Error</th>
                <th>Inspect</th>
              </tr>
            </thead>
            <tbody>
              {#each report.work.stuckEnforcement as item (item.workId)}
                <tr>
                  <td class="font-mono text-xs">{item.workId}</td>
                  <td class="whitespace-nowrap text-xs"
                    >{formatDate(item.since)}</td
                  >
                  <td class="text-xs text-error">{item.error}</td>
                  <td>
                    <a
                      class="link link-primary text-xs"
                      href="/console/admin/sessions"
                    >
                      Sessions
                    </a>
                  </td>
                </tr>
              {/each}
            </tbody>
          </table>
        </div>
      {/if}
      {#if report.work.setAside.length > 0}
        <div class="mt-4 overflow-x-auto">
          <h3
            class="mb-2 text-xs font-medium uppercase tracking-wide text-base-content/60"
          >
            Set aside
          </h3>
          <table class="table table-xs">
            <thead>
              <tr>
                <th>Kind</th>
                <th>At</th>
                <th>Error</th>
                <th>Inspect</th>
              </tr>
            </thead>
            <tbody>
              {#each report.work.setAside as item, idx (`${item.kind}-${item.at}-${idx}`)}
                <tr>
                  <td class="font-mono text-xs">{item.kind}</td>
                  <td class="whitespace-nowrap text-xs"
                    >{formatDate(item.at)}</td
                  >
                  <td class="text-xs text-error">{item.error}</td>
                  <td>
                    <a
                      class="link link-primary text-xs"
                      href={item.kind === "healthStatusEvent"
                        ? "/console/admin/health-events"
                        : "/console/admin/sessions"}
                    >
                      {item.kind === "healthStatusEvent"
                        ? "Health"
                        : "Sessions"}
                    </a>
                  </td>
                </tr>
              {/each}
            </tbody>
          </table>
        </div>
      {/if}
    </div>
  {/if}
</section>
