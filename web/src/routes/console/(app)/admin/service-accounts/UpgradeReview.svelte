<script lang="ts">
  import { newId } from "@oatscenter/trellis";
  import { apis } from "$lib/trellis-apis";
  import { getTrellis } from "$lib/trellis";
  import { projectConsoleError } from "$lib/console/display_value.ts";
  import { isUncertainError } from "$lib/console/mutation.ts";
  import Notice from "$lib/components/Notice.svelte";
  const client = getTrellis();
  let busy = $state(false);
  let error = $state("");
  let message = $state("");
  let previewInput = $state("");
  let impact = $state.raw<{
    review: apis.auth.HttpKeysPreviewInput;
    page: apis.auth.HttpKeysPreviewOutput;
  }>();
  let selections = $state<string[]>([]);
  async function previewAccess(
    after?: apis.auth.HttpKeysPreviewOutput["next"],
  ) {
    busy = true;
    error = "";
    message = "";
    try {
      const input = apis.auth.API.actions["rpc:HttpKeys.Preview"].input.decode(
        JSON.parse(previewInput),
      );
      const review = {
        apiId: input.apiId,
        packageEvidence: input.packageEvidence,
        after,
      };
      const page = await client.httpKeysPreview(review).orThrow();
      impact = { review, page };
      selections = [];
    } catch (e) {
      error = projectConsoleError(e).message;
    } finally {
      busy = false;
    }
  }
</script>

<details class="mt-6 space-y-4 max-w-2xl text-sm">
  <summary class="cursor-pointer font-medium"
    >Advanced · Review access before a provider upgrade</summary
  >
  {#if error}<Notice variant="error">{error}</Notice>{/if}
  {#if message}<Notice variant="success">{message}</Notice>{/if}
  <fieldset class="space-y-3" disabled={busy}>
    {#if impact}
      {@const current = impact}
      <p>
        Selected approvals apply only when this package is accepted. Other
        affected integrations will lose access.
      </p>
      {#each current.page.records as record (record.selection)}
        <label class="flex gap-3 py-3">
          <input
            type="checkbox"
            class="checkbox"
            bind:group={selections}
            value={record.selection}
          />
          <span>
            Current access — {record.approved}<br />Proposed access — {record.proposed}
            <details>
              <summary>Identifiers</summary><code class="break-all"
                >{record.ownerId} / {record.recordId}<br
                />{record.capabilityId}</code
              >
            </details>
          </span>
        </label>
      {:else}
        <p>This package changes no current service account approvals.</p>
      {/each}
      <button
        class="btn btn-primary"
        disabled={busy || !selections.length}
        onclick={async () => {
          busy = true;
          error = "";
          try {
            await client
              .httpKeysStage({
                review: current.review,
                selections,
                idempotencyKey: newId("idempotencyKey"),
              })
              .orThrow();
            impact = undefined;
            selections = [];
            message = "Approvals saved for this upgrade.";
          } catch (e) {
            error = isUncertainError(e)
              ? "Couldn’t confirm approval. Review the package again."
              : projectConsoleError(e).message;
          } finally {
            busy = false;
          }
        }}>Approve selected access</button
      >
      {#if current.page.next}
        <button
          class="btn"
          disabled={busy || selections.length > 0}
          onclick={() => void previewAccess(current.page.next)}>Next</button
        >
      {/if}
      <button class="btn btn-ghost" onclick={() => (impact = undefined)}
        >Close review</button
      >
    {:else}
      <label class="fieldset"
        >Native API ID and package evidence (JSON)
        <textarea class="textarea h-28 w-full" bind:value={previewInput}
        ></textarea>
      </label>
      <button
        class="btn"
        disabled={busy || !previewInput}
        onclick={() => void previewAccess()}>Review changes</button
      >
    {/if}
  </fieldset>
</details>
