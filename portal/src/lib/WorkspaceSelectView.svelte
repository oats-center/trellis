<script lang="ts">
  import type { WorkspaceSelection } from "../portal_types";
  import { knownAs } from "./portal_helpers";
  import SwitchAccountForm from "./SwitchAccountForm.svelte";

  interface Props {
    csrf: string;
    transaction: string;
    query: URLSearchParams;
    failureReference: string | null;
    selection: WorkspaceSelection;
  }

  let { csrf, transaction, query, failureReference, selection }: Props =
    $props();

  const flowTransaction = $derived(selection.transaction || transaction);
  const appName = $derived(selection.clientName ?? selection.clientId);
  const signedInAs = $derived(knownAs(selection));
  const sharedTitles = $derived.by(() => {
    const counts = new Map<string, number>();
    for (const workspace of selection.workspaces) {
      const key = workspace.title.trim().toLowerCase();
      counts.set(key, (counts.get(key) ?? 0) + 1);
    }
    return new Set(
      [...counts.entries()]
        .filter(([, count]) => count > 1)
        .map(([key]) => key),
    );
  });

  function showId(tenantId: string, title: string): boolean {
    const normalized = title.trim().toLowerCase();
    return (
      sharedTitles.has(normalized) || normalized !== tenantId.toLowerCase()
    );
  }
</script>

<main class="card narrow">
  <div class="app">
    <span class="app-icon" aria-hidden="true"
      >{appName.charAt(0).toUpperCase()}</span
    >
    <div>
      <h1>Choose a workspace</h1>
      {#if signedInAs.length}
        <p class="muted">
          Signed in as <strong>{signedInAs[0]}</strong
          >{#if signedInAs[1]}{" "}({signedInAs[1]}){/if}
        </p>
      {/if}
    </div>
  </div>

  <p class="muted">Select which workspace to open in {appName}.</p>

  {#if query.get("error") === "workspace_unavailable" || query.get("error") === "workspace_invalid"}
    <p class="alert error" role="alert">
      That workspace isn't available to your account. Choose another.
    </p>
  {:else if failureReference}
    <p class="alert error" role="alert">
      Something went wrong on the server. Try again.
      <span class="refusal-code">Reference: {failureReference}</span>
    </p>
  {/if}

  {#if selection.workspaces.length === 0}
    <p class="alert error" role="alert">
      Your account doesn't have access to any active workspace. Ask an
      administrator.
    </p>
  {:else}
    <form
      method="post"
      action="/portal/select-workspace"
      class="workspaces"
      data-testid="workspace-select-form"
    >
      <input type="hidden" name="csrf" value={csrf} />
      <input type="hidden" name="transaction" value={flowTransaction} />
      <ul class="workspace-list">
        {#each selection.workspaces as workspace (workspace.tenantId)}
          {@const current = workspace.tenantId === selection.selectedTenantId}
          <li>
            <button
              type="submit"
              name="tenant_id"
              value={workspace.tenantId}
              class={["workspace-choice", current && "current"]}
              disabled={!csrf || !flowTransaction}
              data-testid={`workspace-choice-${workspace.tenantId}`}
            >
              <span class="workspace-meta">
                <span class="workspace-title">
                  {workspace.title}
                  {#if current}
                    <span class="tag">Current</span>
                  {/if}
                </span>
                {#if showId(workspace.tenantId, workspace.title)}
                  <code class="workspace-id">{workspace.tenantId}</code>
                {/if}
                {#if workspace.description}
                  <span class="workspace-desc">{workspace.description}</span>
                {/if}
              </span>
              <span class="workspace-arrow" aria-hidden="true">→</span>
            </button>
          </li>
        {/each}
      </ul>
    </form>
  {/if}

  <SwitchAccountForm
    {csrf}
    field="transaction"
    value={flowTransaction}
    block={true}
  />
</main>
