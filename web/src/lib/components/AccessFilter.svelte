<script lang="ts">
  import Icon from "./Icon.svelte";

  let {
    count,
    search = $bindable(),
    reviewing = $bindable(),
  }: {
    count: number;
    search: string;
    reviewing: boolean;
  } = $props();
</script>

<div class="flex flex-wrap items-center gap-2">
  <label class="input input-sm min-w-0 flex-1 basis-44">
    <Icon name="search" size={15} />
    <input
      type="search"
      aria-label="Filter roles"
      placeholder="Role or API"
      bind:value={search}
      oninput={() => (reviewing = false)}
      onkeydown={(event) => {
        if (event.key === "Enter") event.preventDefault();
      }}
    />
  </label>
  <button
    type="button"
    class="btn btn-sm"
    class:btn-outline={!reviewing}
    class:btn-soft={reviewing}
    aria-pressed={reviewing}
    disabled={!count && !reviewing}
    onclick={() => {
      search = "";
      reviewing = !reviewing;
    }}
  >
    {#if reviewing}Show all roles{:else}<Icon name="check" size={14} /> Selected ({count}){/if}
  </button>
</div>
