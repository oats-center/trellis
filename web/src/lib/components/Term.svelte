<script lang="ts">
  import { GLOSSARY } from "../glossary.ts";

  type Props = {
    term: string;
    class?: string;
  };

  let { term, class: className = "" }: Props = $props();

  const definition = $derived(GLOSSARY[term]);
  const slug = $derived(term.toLowerCase().replace(/[^a-z0-9]+/g, "-"));
  const uid = $props.id();
  const safeUid = uid.replace(/[^a-zA-Z0-9_-]/g, "-");
  const popoverId = $derived(`term-${slug}-${safeUid}`);
  const anchorName = `--trellis-term-${safeUid}`;
</script>

{#if definition}
  <button
    type="button"
    class={["trellis-term", className]}
    style={`anchor-name: ${anchorName}`}
    aria-describedby={popoverId}
    popovertarget={popoverId}>{term}</button
  >
  <div
    id={popoverId}
    class="trellis-term-popover"
    style={`position-anchor: ${anchorName}`}
    popover="auto"
  >
    <p>{definition}</p>
  </div>
{:else}
  <span class={className}>{term}</span>
{/if}
