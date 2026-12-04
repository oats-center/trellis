<script lang="ts">
  import type { DeviceStep } from "../portal_types";
  import { formatDeviceCode, initials, knownAs } from "./portal_helpers";
  import SwitchAccountForm from "./SwitchAccountForm.svelte";

  interface Props {
    csrf: string;
    deviceStep: DeviceStep;
  }

  let { csrf, deviceStep }: Props = $props();

  // Always typed from the device itself, never taken from the link: a link
  // someone else sent would otherwise carry the code of their device.
  let deviceCode = $state("");
</script>

{#snippet signedIn(parts: string[])}
  {#if parts.length}<p class="muted">
      Signed in as <strong>{parts[0]}</strong
      >{#if parts[1]}{" "}({parts[1]}){/if}
    </p>{/if}
{/snippet}

{#if deviceStep.step === "account"}
  {@const person = deviceStep.signedInAs}
  {@const names = knownAs(person)}
  <main class="card narrow">
    <h1>Device activation</h1>
    <p class="muted">Signed in as</p>
    <div class="account">
      {#if person.avatar}<img
          class="avatar"
          src={person.avatar}
          alt=""
        />{:else}<span class="avatar" aria-hidden="true"
          >{initials(names[0] ?? "")}</span
        >{/if}
      <div class="account-names">
        <strong>{names[0] ?? "You"}</strong>
        {#if names[1]}<span class="muted">{names[1]}</span>{/if}
      </div>
    </div>
    <a
      class="button primary block"
      href={`/device?transaction=${encodeURIComponent(deviceStep.transaction)}`}
      >Continue</a
    >
    <SwitchAccountForm
      {csrf}
      field="transaction"
      value={deviceStep.transaction}
      block={true}
    />
  </main>
{:else if deviceStep.step === "confirm" && deviceStep.request}
  {@const request = deviceStep.request}
  {@const minutes = Math.max(
    0,
    Math.round((Date.now() - request.requestedAt) / 60_000),
  )}
  <main class="card narrow">
    <h1>Is this your device?</h1>
    {@render signedIn(knownAs(deviceStep.signedInAs))}
    <p class="muted">
      Check that these details match the device in front of you.
    </p>
    <dl class="device-details">
      <dt>App</dt>
      <dd>{request.clientName ?? request.clientId}</dd>
      <dt>Kind</dt>
      <dd>
        Installed app{request.registered
          ? ", registered by your administrator"
          : ", unverified"}
      </dd>
      <dt>Code</dt>
      <dd><code>{request.userCode}</code></dd>
      <dt>Requested</dt>
      <dd>
        <time datetime={new Date(request.requestedAt).toISOString()}
          >{minutes === 0
            ? "Just now"
            : minutes === 1
              ? "1 minute ago"
              : `${minutes} minutes ago`}</time
        >
      </dd>
      {#if request.requestedFrom}<dt>From</dt>
        <dd><code>{request.requestedFrom}</code></dd>{/if}
      {#if request.deviceName}<dt>Device says it is</dt>
        <dd>{request.deviceName}</dd>{/if}
    </dl>
    <p class="alert warn">
      If someone sent you this code or link, cancel: continuing gives them
      access as you.
    </p>
    <form method="post" action="/portal/device/confirm">
      <input type="hidden" name="csrf" value={csrf} />
      <input type="hidden" name="transaction" value={deviceStep.transaction} />
      <div class="actions">
        <button name="decision" value="cancel" type="submit">Cancel</button>
        <button name="decision" value="confirm" type="submit" class="primary"
          >Yes, this is my device</button
        >
      </div>
    </form>
  </main>
{:else if deviceStep.step === "code"}
  <main class="card narrow">
    <h1>Connect a device</h1>
    {@render signedIn(knownAs(deviceStep.signedInAs))}
    <p class="muted">Enter the code shown on your device.</p>
    <form method="post" action={`/portal/device`}>
      <input type="hidden" name="csrf" value={csrf} />
      <input type="hidden" name="transaction" value={deviceStep.transaction} />
      <label class="field" for="user-code">Code</label>
      <input
        id="user-code"
        class="code-input"
        name="user_code"
        type="text"
        bind:value={
          () => deviceCode, (value) => (deviceCode = formatDeviceCode(value))
        }
        placeholder="XXXX-XXXX"
        maxlength="9"
        autocomplete="off"
        autocapitalize="characters"
        spellcheck="false"
        required
      />
      <button class="primary block" type="submit" disabled={!csrf}
        >Continue</button
      >
    </form>
    <p class="hint">Only enter a code from a device you are setting up.</p>
  </main>
{/if}
