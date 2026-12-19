<script lang="ts">
  import { getTrellis } from "$lib/trellis";
  import { resolve } from "$lib/console_paths";
  import { getConsoleAuthority } from "$lib/console/authority.svelte.ts";
  import { canPerform } from "$lib/console/operations.ts";
  import { traverseAll } from "$lib/console/paging.ts";
  import {
    friendlyDuration,
    jobStateLabel,
    sentenceName,
  } from "$lib/console/plain_labels.ts";
  import { formatTimestamp } from "$lib/console/display_value.ts";
  import Panel from "$lib/components/Panel.svelte";
  import StatusBadge from "$lib/components/StatusBadge.svelte";
  import Icon from "$lib/components/Icon.svelte";
  import type { JobInspection } from "$lib/jobs_page.ts";
  import type { apis } from "$lib/trellis-apis";

  type Member = apis.jobs.QueryOutput["items"][number];
  type Job = Member | JobInspection["job"] | JobInspection["related"][number];
  type Branch = { id: string; job?: Job; children: Branch[] };
  let {
    inspection,
    serviceName,
  }: {
    inspection: JobInspection;
    serviceName: (id: string) => string;
  } = $props();
  const trellis = getTrellis();
  const authority = getConsoleAuthority();
  const time = new Intl.DateTimeFormat(undefined, {
    hour: "numeric",
    minute: "2-digit",
    second: "2-digit",
    fractionalSecondDigits: 3,
  });
  const dateTime = new Intl.DateTimeFormat(undefined, {
    month: "short",
    day: "numeric",
    hour: "numeric",
    minute: "2-digit",
    second: "2-digit",
    fractionalSecondDigits: 3,
  });
  const selected = $derived(inspection.job);
  const root = $derived(
    selected.lineage?.rootJobId ??
      inspection.lineage?.rootJobId ??
      selected.lineage?.parentJobId ??
      selected.id,
  );
  let family = $state.raw<readonly Member[]>([]);
  let incomplete = $state(false);
  let loading = $state(true);

  // Inspect's related matches are a sample and can include jobs from other trees.
  $effect(() => {
    const current = inspection;
    const rootJobId = root;
    const allowed = canPerform(authority.authority, "jobsQuery");
    let disposed = false;
    loading = allowed;
    incomplete = !allowed;
    if (!allowed) {
      family = [];
      return;
    }
    void traverseAll<Member>(async (page) => {
      if (disposed) return { items: [] };
      const response = await trellis
        .jobsQuery({ search: rootJobId, page })
        .orThrow();
      return { items: response.items, cursor: response.page.nextCursor };
    }).then((result) => {
      if (disposed || inspection !== current) return;
      // A text match is not evidence of a relationship.
      family = result.items.filter(
        (job) => job.id === rootJobId || job.lineage?.rootJobId === rootJobId,
      );
      incomplete = !result.complete;
      loading = false;
    });
    return () => {
      disposed = true;
    };
  });

  const graph = $derived.by(() => {
    const nodes = new Map<string, Branch>();
    function node(id: string): Branch {
      let item = nodes.get(id);
      if (!item) {
        item = { id, children: [] };
        nodes.set(id, item);
      }
      return item;
    }
    node(root);
    for (const job of inspection.related) {
      if (
        job.lineage?.rootJobId === root ||
        job.lineage?.parentJobId === root ||
        job.id === root ||
        job.id === selected.lineage?.parentJobId
      )
        node(job.id).job = job;
    }
    for (const job of family) node(job.id).job = job;
    node(selected.id).job = selected;
    const parents = new Map<string, string>();
    for (const item of nodes.values()) {
      const parent =
        item.job?.lineage?.parentJobId ??
        (item.id === selected.id ? inspection.lineage?.parentJobId : undefined);
      if (parent && item.id !== root) {
        parents.set(item.id, parent);
        node(parent).children.push(item);
      }
    }
    const ancestors = new Map<string, number>();
    let ancestor = parents.get(selected.id);
    while (ancestor && !ancestors.has(ancestor) && ancestor !== selected.id) {
      ancestors.set(ancestor, ancestors.size + 1);
      ancestor = parents.get(ancestor);
    }
    const order = (a: Branch, b: Branch) =>
      (a.job?.createdAt ?? "").localeCompare(b.job?.createdAt ?? "") ||
      a.id.localeCompare(b.id);
    for (const item of nodes.values()) {
      item.children.sort(order);
      // Keep the path through the selected job in view on wide fan-outs.
      if (ancestors.has(item.id) && item.children.length > 2) {
        const at = item.children.findIndex(
          (child) => child.id === selected.id || ancestors.has(child.id),
        );
        if (at >= 0) {
          const [next] = item.children.splice(at, 1);
          item.children.splice(Math.floor(item.children.length / 2), 0, next!);
        }
      }
    }
    const roots = [...nodes.values()]
      .filter((item) => !parents.has(item.id))
      .sort(order);
    // Broken links or cycles must never lose a record or recurse forever.
    const seen = new Set<string>();
    for (const start of [...roots, ...nodes.values()]) {
      if (seen.has(start.id)) continue;
      if (parents.has(start.id)) roots.push(start);
      const stack = [start];
      seen.add(start.id);
      while (stack.length) {
        const item = stack.pop()!;
        item.children = item.children.filter((child) => {
          if (seen.has(child.id)) return false;
          seen.add(child.id);
          stack.push(child);
          return true;
        });
      }
    }
    return {
      roots,
      ancestors,
      count: nodes.size,
      others: inspection.related.filter((job) => !nodes.has(job.id)),
    };
  });
  // Lay out one column per generation. Each leaf has its own lane, with
  // parents centered over their children. Avoid recursion for deep workflows.
  const width = 176,
    height = 106,
    column = 244,
    lane = 124,
    pad = 14;
  type Positioned = {
    item: Branch;
    parent?: Positioned;
    distance: number | null;
    x: number;
    y: number;
  };
  const layout = $derived.by(() => {
    const stack: Positioned[] = graph.roots.toReversed().map((item) => ({
      item,
      distance: null,
      x: pad,
      y: 0,
    }));
    const nodes: Positioned[] = [];
    const index = new Map<string, Positioned>();
    let leaves = 0;
    let right = 0;
    while (stack.length) {
      const node = stack.pop()!;
      const { item, distance, x } = node;
      nodes.push(node);
      index.set(item.id, node);
      right = Math.max(right, x + width);
      if (!item.children.length) node.y = pad + leaves++ * lane;
      for (const child of item.children.toReversed()) {
        stack.push({
          item: child,
          parent: node,
          x: x + column,
          y: 0,
          distance:
            item.id === selected.id
              ? 1
              : distance === null
                ? null
                : distance + 1,
        });
      }
    }
    for (const node of nodes.toReversed()) {
      const children = node.item.children;
      if (children.length) {
        node.y =
          (index.get(children[0]!.id)!.y + index.get(children.at(-1)!.id)!.y) /
          2;
      }
    }
    const edges = nodes
      .flatMap(({ parent, item, distance, x, y }) => {
        if (!parent) return [];
        const direct =
          distance !== null ||
          item.id === selected.id ||
          graph.ancestors.has(item.id);
        const waiting = parent.item.job?.waitingOn?.some(
          ({ target }) => target.kind === "job" && target.id === item.id,
        );
        const start = parent.x + width,
          end = x - 2;
        const y1 = parent.y + height / 2,
          y2 = y + height / 2;
        const failed = item.job && jobStateLabel(item.job).tone === "unhealthy";
        const kind = waiting
          ? "wait"
          : failed
            ? "failed"
            : direct
              ? "direct"
              : "side";
        return [
          {
            kind,
            direct,
            d: `M${start},${y1} C${start + 36},${y1} ${end - 40},${y2} ${end - 8},${y2} H${end}`,
          },
        ];
      })
      .sort(
        (a, b) => Number(a.kind === "direct") - Number(b.kind === "direct"),
      );
    return {
      nodes,
      edges,
      active: index.get(selected.id)!,
      width: right + pad,
      height: (leaves - 1) * lane + height + pad * 2,
    };
  });
  let viewport = $state<HTMLElement>();
  let available = $state(0);
  let scale = $state<number | "fit" | "focus">("focus");
  const fit = $derived(
    Math.min(
      1,
      (available || layout.width) / layout.width,
      520 / layout.height,
    ),
  );
  const zoom = $derived(
    scale === "fit" ? fit : scale === "focus" ? Math.max(0.85, fit) : scale,
  );
  function center() {
    if (!viewport) return;
    viewport.scrollLeft =
      (layout.active.x + width / 2) * zoom - viewport.clientWidth / 2;
    viewport.scrollTop =
      (layout.active.y + height / 2) * zoom - viewport.clientHeight / 2;
  }
  $effect(() => {
    if (!loading && available) center();
  });
  const reasons: Record<string, string> = {
    trace: "Shared trace",
    operation: "Same operation",
    concurrency: "Shared queue key",
    wait: "Wait dependency",
    parent: "Same parent",
    root: "Same root",
  };
</script>

{#if graph.count > 1 || graph.others.length || incomplete}
  <Panel title="Related jobs">
    {#snippet actions()}
      <div class="flex items-center gap-1">
        <button
          class="btn btn-ghost btn-xs"
          aria-label="Zoom out"
          disabled={zoom <= 0.25}
          onclick={() => (scale = Math.max(0.25, zoom - 0.15))}
          ><Icon name="minus" size={16} /></button
        >
        <span class="text-xs tabular-nums">{Math.round(zoom * 100)}%</span>
        <button
          class="btn btn-ghost btn-xs"
          aria-label="Zoom in"
          disabled={zoom >= 1.6}
          onclick={() => (scale = Math.min(1.6, zoom + 0.15))}
          ><Icon name="plus" size={16} /></button
        >
        <button class="btn btn-outline btn-xs" onclick={() => (scale = "fit")}
          >Fit all</button
        >
        <button
          class="btn btn-outline btn-xs"
          onclick={() => {
            scale = "focus";
            center();
          }}>Center job</button
        >
      </div>
    {/snippet}
    {#if incomplete}<p class="text-sm mb-3">
        Some jobs could not be loaded. Refresh to try again or check your access
        to Jobs.
      </p>{/if}
    <div class="legend">
      <strong>{graph.count} {graph.count === 1 ? "job" : "jobs"}</strong>
      <span><i class="direct"></i>Parent → child on this path</span>
      {#if layout.edges.some((edge) => !edge.direct && edge.kind !== "wait")}<span
          ><i class="side"></i>Other branches</span
        >{/if}
      {#if layout.edges.some((edge) => edge.kind.startsWith("failed"))}<span
          ><i class="failed"></i>Needs attention</span
        >{/if}
      {#if layout.edges.some((edge) => edge.kind === "wait")}<span
          ><i class="wait"></i>Waiting for child</span
        >{/if}
    </div>
    <nav
      bind:this={viewport}
      bind:clientWidth={available}
      aria-label="Job family"
      class="viewport"
    >
      <div
        class="bounds"
        style:width={layout.width * zoom + "px"}
        style:height={layout.height * zoom + "px"}
      >
        <div class="scene" style:transform={"scale(" + zoom + ")"}>
          <svg aria-hidden="true" width={layout.width} height={layout.height}>
            <defs>
              {#each ["direct", "side", "wait", "failed"] as kind}
                <marker
                  id={"job-" + kind}
                  markerWidth="9"
                  markerHeight="10"
                  refX="8"
                  refY="5"
                  orient="auto"
                  markerUnits="userSpaceOnUse"
                >
                  <path
                    class={kind}
                    d="M0,0 L9,5 L0,10 Z"
                    fill="currentColor"
                  />
                </marker>
              {/each}
            </defs>
            {#each layout.edges as edge}
              <path
                class={edge.kind}
                class:side={!edge.direct && edge.kind !== "wait"}
                d={edge.d}
                fill="none"
                stroke="currentColor"
                marker-end={"url(#job-" + edge.kind + ")"}
              />
            {/each}
          </svg>
          {#each layout.nodes as { item, distance, x, y } (item.id)}
            {@const current = item.id === selected.id}
            {@const up = graph.ancestors.get(item.id)}
            {@const relation = current
              ? "This job"
              : up === 1
                ? "Parent"
                : up === 2
                  ? "Grandparent"
                  : up
                    ? `${up} levels up`
                    : distance === 1
                      ? "Child"
                      : distance === 2
                        ? "Grandchild"
                        : distance
                          ? `${distance} levels down`
                          : item.id === root
                            ? "Root"
                            : item.job?.lineage?.parentJobId ===
                                selected.lineage?.parentJobId
                              ? "Sibling"
                              : "Related"}

            {@const job = item.job}
            {@const state = job ? jobStateLabel(job) : undefined}
            {@const elapsed =
              job && "runtimeMs" in job && job.runtimeMs !== undefined
                ? Number(job.runtimeMs)
                : job?.startedAt && job.completedAt
                  ? Date.parse(job.completedAt) - Date.parse(job.startedAt)
                  : undefined}
            <a
              href={resolve(`/admin/jobs/${encodeURIComponent(item.id)}`)}
              class="node"
              aria-current={current ? "page" : undefined}
              style:left={x + "px"}
              style:top={y + "px"}
              style:width={width + "px"}
              style:height={height + "px"}
              title={job
                ? [
                    sentenceName(job.type),
                    serviceName(job.service),
                    formatTimestamp(job.createdAt, (d) => dateTime.format(d)),
                  ].join(" · ")
                : "Job unavailable"}
            >
              <div class="flex items-center justify-between gap-1">
                <span
                  >{relation}{item.id === root && relation !== "Root"
                    ? " · Root"
                    : ""}</span
                >
                {#if elapsed !== undefined && elapsed >= 0}<span
                    class="tabular-nums text-base-content/75"
                    >{friendlyDuration(elapsed)}</span
                  >{/if}
              </div>
              <strong class="truncate text-sm"
                >{job ? sentenceName(job.type) : "Job unavailable"}</strong
              >
              {#if job}<span class="truncate text-base-content/75"
                  >{job.service !== selected.service
                    ? serviceName(job.service)
                    : formatTimestamp(job.createdAt, (d) =>
                        time.format(d),
                      )}</span
                >{/if}
              {#if state}<div class="flex gap-2 items-center">
                  <StatusBadge
                    label={state.label}
                    status={state.tone}
                    dot
                  />{#if job && job.tries > 1n}{job.tries} tries{/if}
                </div>{/if}
            </a>
          {/each}
        </div>
      </div>
    </nav>
    {#if graph.others.length}
      <details class="mt-3 text-sm">
        <summary class="cursor-pointer font-medium"
          >Other connections ({graph.others.length})</summary
        >
        {#each graph.others as other (other.id)}
          {@const state = jobStateLabel(other)}
          <a
            class="flex items-center gap-3 py-2"
            href={resolve(`/admin/jobs/${encodeURIComponent(other.id)}`)}
          >
            <span class="break-anywhere"
              >{sentenceName(other.type)} · {serviceName(other.service)}<small
                class="block"
                >{reasons[other.matchedBy ?? ""] ?? "Related job"} · {formatTimestamp(
                  other.createdAt,
                  (d) => dateTime.format(d),
                )}</small
              ></span
            >
            <StatusBadge label={state.label} status={state.tone} />
            <Icon name="chevronRight" size={15} />
          </a>
        {/each}
      </details>
    {/if}
  </Panel>
{/if}

<style>
  .legend,
  .legend span {
    display: flex;
    align-items: center;
    gap: 0.5rem;
  }
  .legend {
    flex-wrap: wrap;
    gap: 0.5rem 1.2rem;
    margin-bottom: 0.8rem;
    font-size: 0.8rem;
  }
  .legend i {
    display: inline-block;
    width: 1.7rem;
    border-top: 2px solid;
  }
  .legend .side {
    border-top-style: dashed;
  }
  .legend .wait {
    border-top-style: dotted;
  }
  .viewport {
    overflow: auto;
    max-height: calc(520px + 1.5rem);
    background: var(--color-base-200);
    border-radius: var(--radius-box);
  }
  .bounds {
    position: relative;
    margin-inline: auto;
    overflow: clip;
  }
  .scene {
    position: absolute;
    transform-origin: top left;
  }
  .direct {
    color: var(--color-primary);
    stroke-width: 2.6;
  }
  .side {
    color: color-mix(
      in oklab,
      var(--color-base-content) 50%,
      var(--color-base-100)
    );
    stroke-width: 1.6;
    stroke-dasharray: 5 4;
  }
  .wait {
    color: var(--color-warning);
    stroke-width: 3;
    stroke-dasharray: 3 3;
  }
  .failed {
    color: var(--color-error);
    stroke-width: 2.4;
  }
  .node {
    position: absolute;
    display: flex;
    flex-direction: column;
    justify-content: center;
    gap: 4px;
    padding: 8px 10px;
    font-size: 12px;
    border: 1px solid
      color-mix(in oklab, var(--color-base-content) 27%, transparent);
    background: var(--color-base-100);
    border-radius: var(--radius-field);
  }
  .node[aria-current] {
    border: 2px solid var(--color-primary);
    background: color-mix(
      in oklab,
      var(--color-primary) 9%,
      var(--color-base-100)
    );
  }
  .node[aria-current] div:first-child {
    font-weight: 650;
  }
  .node:hover,
  .node:focus-visible {
    outline: 2px solid var(--color-primary);
    outline-offset: 2px;
  }
</style>
