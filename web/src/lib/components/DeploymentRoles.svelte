<script lang="ts">
  import type { apis } from "$lib/trellis-apis";
  import { capabilityArea } from "$lib/console/capability_areas.ts";
  type Deployment = apis.auth.DeploymentsGetOutput["deployment"];
  let {
    roles,
    state,
  }: { roles: Deployment["roles"]; state?: Deployment["state"] } = $props();
</script>

<section
  class="rounded-box border border-base-300 bg-base-100"
  aria-label="Roles and access"
>
  <div class="p-4">
    <h2 class="font-semibold">Roles &amp; access</h2>
    <p class="mt-1 text-sm text-base-content/75">
      {#if !roles}Role details unavailable.
      {:else if !roles.length}This deployment requests no API roles.
      {:else if state === "disabled" || state === "removed"}This deployment is {state}.
        Its instances cannot use these roles.
      {:else}Each new instance receives both required and optional roles.
        Missing required access prevents it from connecting.{/if}
    </p>
  </div>
  {#each roles ?? [] as role (role.roleId)}
    <div
      class="flex flex-wrap items-start gap-x-4 gap-y-2 border-t border-base-300 p-4 text-sm"
    >
      <div class="min-w-0 flex-1 basis-60 wrap-anywhere">
        <p><strong>{role.title}</strong> · {capabilityArea(role.roleId).api}</p>
        <p class="mt-1 text-base-content/75">{role.description}</p>
        {#if role.available === false}<code class="text-xs">{role.roleId}</code
          >{/if}
      </div>
      <span>{role.required ? "Required" : "Optional"}</span>
      {#if role.available === false}<span class="badge badge-warning badge-soft"
          >Unavailable</span
        >
      {:else if state === "enabled"}<span class="badge badge-success badge-soft"
          >Granted</span
        >
      {:else if state}<span class="badge badge-ghost">Inactive</span>{/if}
    </div>
  {/each}
</section>
