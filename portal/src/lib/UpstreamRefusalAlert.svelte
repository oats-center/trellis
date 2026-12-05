<script lang="ts">
  import { errorReference, type Refusal } from "../portal_types";

  interface Props {
    refusal: Refusal | undefined;
  }

  let { refusal }: Props = $props();
</script>

<p class="alert error" role="alert">
  {#if refusal}
    {@const name = refusal.provider ?? "your OIDC sign-in"}
    {refusal.fromProvider
      ? `${name} refused the sign-in`
      : `Sign-in with ${name} didn't finish`}{refusal.description
      ? `: ${refusal.description}`
      : "."}
    <span class="refusal-code">({refusal.error})</span>
    {#if errorReference(refusal.reference)}
      <span class="refusal-code">Reference: {refusal.reference}</span>
    {/if}
  {:else}
    OIDC sign-in wasn't completed. Try again.
  {/if}
</p>
