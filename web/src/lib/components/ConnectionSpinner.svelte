<script lang="ts">
  import { onMount } from "svelte";

  let visible = $state(false);
  onMount(() => {
    const timer = setTimeout(() => (visible = true), 3000);
    return () => clearTimeout(timer);
  });
</script>

<span class="grid size-6 place-items-center">
  {#if visible}<span
      role="progressbar"
      aria-label="Connecting to Trellis"
      class="loading loading-spinner loading-md text-base-content/60"
    ></span>{/if}
</span>
