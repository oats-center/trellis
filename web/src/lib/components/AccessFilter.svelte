<script lang="ts">
  import Icon from "./Icon.svelte";

  let {
    kind,
    count,
    placeholder = kind === "roles" ? "Role or permission" : "Permission or API",
    search = $bindable(),
    reviewing = $bindable(),
  }: {
    kind: "roles" | "permissions";
    count: number;
    placeholder?: string;
    search: string;
    reviewing: boolean;
  } = $props();
</script>

<div class="flex flex-wrap items-center gap-2">
  <label class="input input-sm min-w-0 flex-1 basis-44">
    <Icon name="search" size={15} />
    <input
      type="search"
      aria-label={"Filter " + kind}
      {placeholder}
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
    {#if reviewing}Show all {kind}{:else}<Icon name="check" size={14} /> Selected
      ({count}){/if}
  </button>
</div>
