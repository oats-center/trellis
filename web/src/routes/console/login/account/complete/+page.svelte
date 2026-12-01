<script lang="ts">
  import TrellisLogo from "$lib/components/TrellisLogo.svelte";
</script>

<svelte:head><title>Authentication complete | Trellis</title></svelte:head>

<main class="flex min-h-screen justify-center bg-base-200 p-6">
  <div class="flex w-full max-w-lg flex-col gap-7">
    <header class="border-b border-base-300 pb-6">
      <TrellisLogo />
    </header>
    <div class="flex flex-col gap-6">
      <div>
        <p class="text-sm font-semibold uppercase tracking-wide text-success">
          Account ready
        </p>
        <h1 class="mt-2 text-3xl font-semibold text-base-content">
          Authentication complete
        </h1>
      </div>
      <p class="text-base-content/70">
        Your account change was saved. You can close this tab and return to the
        application that started the request.
      </p>
      <div>
        <a class="btn btn-primary" href="/console">Open Console</a>
      </div>
    </div>
  </div>
</main>
