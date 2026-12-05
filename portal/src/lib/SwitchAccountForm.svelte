<script lang="ts">
  interface Props {
    csrf: string;
    field: string;
    value: string;
    block?: boolean;
  }

  let { csrf, field, value, block = false }: Props = $props();
</script>

<!-- Signs this browser in again for the same flow, which keeps its request. -->
<form class="switch" method="post" action="/portal/switch-account">
  <input type="hidden" name="csrf" value={csrf} />
  <input type="hidden" name={field} {value} />
  <button class={block ? "block" : "link"} type="submit"
    >Use a different account</button
  >
</form>
