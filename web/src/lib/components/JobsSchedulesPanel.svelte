<script lang="ts">
  import { onMount } from "svelte";
  import { isErr } from "@oatscenter/result";
  import { type apis } from "$lib/trellis-apis";
  import { getConsoleAuthority } from "$lib/console/authority.svelte.ts";
  import { canPerform } from "$lib/console/operations.ts";
  import { errorMessage } from "$lib/format";
  import { getTrellis } from "$lib/trellis";
  import DataTable from "$lib/components/DataTable.svelte";
  import EmptyState from "$lib/components/EmptyState.svelte";
  import Notice from "$lib/components/Notice.svelte";
  import Panel from "$lib/components/Panel.svelte";
  import StatusBadge from "$lib/components/StatusBadge.svelte";

  type ScheduleView = apis.jobs.ListSchedulesOutput["schedules"][number];

  const trellis = getTrellis();
  const authority = getConsoleAuthority();
  const canManage = $derived(
    canPerform(authority.authority, "jobsPauseSchedule"),
  );

  let loading = $state(true);
  let busyKey = $state<string | null>(null);
  let error = $state<string | null>(null);
  let actionMessage = $state<string | null>(null);
  let schedules = $state.raw<ScheduleView[]>([]);
  let editingKey = $state<string | null>(null);
  let overrideCron = $state("");
  let overrideTimezone = $state("");
  let overrideEveryMs = $state("");

  function keyOf(s: ScheduleView): string {
    return `${s.deploymentId}:${s.jobType}`;
  }

  function cadenceLabel(s: ScheduleView): string {
    if (s.cron) {
      return `${s.cron} (${s.timezone ?? "UTC"})`;
    }
    if (s.everyMs !== undefined) {
      const ms = Number(s.everyMs);
      if (ms % 60_000 === 0) return `every ${ms / 60_000}m`;
      if (ms % 1_000 === 0) return `every ${ms / 1_000}s`;
      return `every ${ms}ms`;
    }
    return "—";
  }

  async function loadSchedules(): Promise<void> {
    loading = true;
    error = null;
    const result = await trellis.listSchedules({}, { timeout: 10_000 }).take();
    if (isErr(result)) {
      error = errorMessage(result.error);
    } else {
      schedules = result.schedules;
    }
    loading = false;
  }

  async function togglePause(s: ScheduleView): Promise<void> {
    busyKey = keyOf(s);
    error = null;
    actionMessage = null;
    const req = {
      service: s.service,
      jobType: s.jobType,
      deploymentId: s.deploymentId,
    };
    const result = s.paused
      ? await trellis.resumeSchedule(req, { timeout: 10_000 }).take()
      : await trellis.pauseSchedule(req, { timeout: 10_000 }).take();
    busyKey = null;
    if (isErr(result)) {
      error = errorMessage(result.error);
      return;
    }
    actionMessage = s.paused ? `Resumed ${s.jobType}.` : `Paused ${s.jobType}.`;
    await loadSchedules();
  }

  async function triggerNow(s: ScheduleView): Promise<void> {
    busyKey = keyOf(s);
    error = null;
    actionMessage = null;
    const result = await trellis
      .triggerSchedule(
        {
          service: s.service,
          jobType: s.jobType,
          deploymentId: s.deploymentId,
        },
        { timeout: 10_000 },
      )
      .take();
    busyKey = null;
    if (isErr(result)) {
      error = errorMessage(result.error);
      return;
    }
    actionMessage = `Triggered ${s.jobType} (job ${result.jobId}).`;
    await loadSchedules();
  }

  function startOverride(s: ScheduleView): void {
    editingKey = keyOf(s);
    overrideCron = s.cron ?? "";
    overrideTimezone = s.timezone ?? "";
    overrideEveryMs = s.everyMs !== undefined ? String(s.everyMs) : "";
  }

  async function saveOverride(s: ScheduleView): Promise<void> {
    error = null;
    actionMessage = null;
    const cron = overrideCron.trim() || undefined;
    const timezone = overrideTimezone.trim() || undefined;
    const trimmedEvery = overrideEveryMs.trim();
    let everyMs: bigint | undefined;
    if (trimmedEvery) {
      if (!/^\d+$/.test(trimmedEvery)) {
        error = "Interval must be a positive whole number of milliseconds.";
        return;
      }
      everyMs = BigInt(trimmedEvery);
      if (everyMs <= 0n) {
        error = "Interval must be a positive whole number of milliseconds.";
        return;
      }
    }
    busyKey = keyOf(s);
    try {
      const result = await trellis
        .overrideSchedule(
          {
            service: s.service,
            jobType: s.jobType,
            deploymentId: s.deploymentId,
            cron,
            timezone,
            everyMs,
          },
          { timeout: 10_000 },
        )
        .take();
      if (isErr(result)) {
        error = errorMessage(result.error);
        return;
      }
      editingKey = null;
      actionMessage = `Saved schedule override for ${s.jobType}.`;
      await loadSchedules();
    } finally {
      busyKey = null;
    }
  }

  async function resetOverride(s: ScheduleView): Promise<void> {
    busyKey = keyOf(s);
    error = null;
    actionMessage = null;
    const result = await trellis
      .resetSchedule(
        {
          service: s.service,
          jobType: s.jobType,
          deploymentId: s.deploymentId,
        },
        { timeout: 10_000 },
      )
      .take();
    busyKey = null;
    if (isErr(result)) {
      error = errorMessage(result.error);
      return;
    }
    editingKey = null;
    actionMessage = `Restored contract default schedule for ${s.jobType}.`;
    await loadSchedules();
  }

  onMount(() => {
    void loadSchedules();
  });
</script>

<Panel title="Recurring schedules">
  {#snippet actions()}
    <button
      type="button"
      class="btn btn-outline btn-xs"
      disabled={loading}
      onclick={() => void loadSchedules()}>Refresh</button
    >
  {/snippet}

  {#if error}
    <Notice variant="error">{error}</Notice>
  {/if}
  {#if actionMessage}
    <Notice variant="info">{actionMessage}</Notice>
  {/if}

  {#if loading}
    <p class="text-sm text-base-content/70">Loading schedules…</p>
  {:else if schedules.length === 0}
    <EmptyState
      title="No recurring job schedules"
      description="Jobs that declare a schedule block in their service contract appear here."
    />
  {:else}
    <DataTable>
      <thead>
        <tr>
          <th scope="col">Job</th>
          <th scope="col">Cadence</th>
          <th scope="col">Policy</th>
          <th scope="col">Status</th>
          <th scope="col">Next / Last run</th>
          <th scope="col">Counts</th>
          {#if canManage}<th scope="col">Actions</th>{/if}
        </tr>
      </thead>
      <tbody>
        {#each schedules as sched (keyOf(sched))}
          {@const rowKey = keyOf(sched)}
          {@const rowBusy = busyKey === rowKey}
          <tr>
            <td>
              <div class="font-medium">{sched.jobType}</div>
              <div class="text-xs text-base-content/60">{sched.service}</div>
            </td>
            <td>
              <code>{cadenceLabel(sched)}</code>
              {#if sched.overridden}
                <span class="badge badge-warning badge-xs ml-1">Overridden</span
                >
              {/if}
            </td>
            <td class="text-xs text-base-content/70">
              <div>overlap: {sched.overlap}</div>
              <div>misfire: {sched.misfire}</div>
            </td>
            <td>
              <StatusBadge
                status={sched.paused ? "offline" : "healthy"}
                label={sched.paused ? "Paused" : "Active"}
              />
            </td>
            <td class="text-xs">
              <div>Next: {sched.nextRunAt ?? "—"}</div>
              <div class="text-base-content/60">
                Last: {sched.lastRunAt ?? "never"}
              </div>
            </td>
            <td class="text-xs text-base-content/70">
              <div>runs: {sched.totalRuns.toString()}</div>
              <div>
                skipped: {(
                  sched.totalSkippedOverlap + sched.totalSkippedMisfire
                ).toString()}
              </div>
            </td>
            {#if canManage}
              <td>
                <div class="flex flex-wrap gap-1">
                  <button
                    type="button"
                    class="btn btn-outline btn-xs"
                    disabled={rowBusy}
                    onclick={() => void togglePause(sched)}
                  >
                    {sched.paused ? "Resume" : "Pause"}
                  </button>
                  <button
                    type="button"
                    class="btn btn-outline btn-xs"
                    disabled={rowBusy}
                    onclick={() => void triggerNow(sched)}
                  >
                    Trigger now
                  </button>
                  <button
                    type="button"
                    class="btn btn-ghost btn-xs"
                    disabled={rowBusy}
                    onclick={() =>
                      editingKey === rowKey
                        ? (editingKey = null)
                        : startOverride(sched)}
                  >
                    {editingKey === rowKey ? "Close" : "Override"}
                  </button>
                  {#if sched.overridden}
                    <button
                      type="button"
                      class="btn btn-ghost btn-xs"
                      disabled={rowBusy}
                      onclick={() => void resetOverride(sched)}
                    >
                      Reset
                    </button>
                  {/if}
                </div>
                {#if editingKey === rowKey}
                  <form
                    class="mt-2 flex flex-wrap items-end gap-2"
                    onsubmit={(e) => {
                      e.preventDefault();
                      void saveOverride(sched);
                    }}
                  >
                    <label class="text-xs">
                      Cron
                      <input
                        class="input input-bordered input-xs block w-36"
                        bind:value={overrideCron}
                        placeholder="0 2 * * *"
                      />
                    </label>
                    <label class="text-xs">
                      Timezone
                      <input
                        class="input input-bordered input-xs block w-36"
                        bind:value={overrideTimezone}
                        placeholder="UTC"
                      />
                    </label>
                    <label class="text-xs">
                      Every (ms)
                      <input
                        class="input input-bordered input-xs block w-28"
                        bind:value={overrideEveryMs}
                        placeholder="60000"
                      />
                    </label>
                    <button
                      type="submit"
                      class="btn btn-primary btn-xs"
                      disabled={rowBusy}
                    >
                      Save
                    </button>
                  </form>
                {/if}
              </td>
            {/if}
          </tr>
        {/each}
      </tbody>
    </DataTable>
  {/if}
</Panel>
