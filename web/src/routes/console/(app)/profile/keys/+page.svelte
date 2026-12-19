<script lang="ts">
  import ApiKeys from "$lib/components/ApiKeys.svelte";
  import PageToolbar from "$lib/components/PageToolbar.svelte";
  import { getConsoleAuthority } from "$lib/console/authority.svelte.ts";
  import { canPerform } from "$lib/console/operations.ts";
  import { resolve } from "$app/paths";
  const auth = getConsoleAuthority();
</script>

<PageToolbar
  title="Personal API keys"
  description="These keys call HTTP APIs as you."
/>
{#if canPerform(auth.authority, "httpKeysList")}
  <ApiKeys />
  {#if canPerform(auth.authority, "serviceAccountsList")}
    <p class="mt-4 text-sm">
      For shared automation, use a <a
        class="font-medium underline"
        href={resolve("/console/admin/service-accounts")}>service account</a
      >.
    </p>
  {/if}
{:else}
  <p>You need permission to manage personal API keys.</p>
{/if}
