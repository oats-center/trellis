<script lang="ts">
  import { onMount, untrack } from "svelte";
  import type { Consent, Group } from "../portal_types";
  import { areaOf, knownAs, sentence, toChoice } from "./portal_helpers";
  import SwitchAccountForm from "./SwitchAccountForm.svelte";

  interface Props {
    csrf: string;
    transaction: string;
    query: URLSearchParams;
    view: Consent;
    confirmAccount: boolean;
  }

  let { csrf, transaction, query, view, confirmAccount }: Props = $props();

  let selected = $state<string[]>(
    untrack(() =>
      view.capabilities
        .filter((item) => item.selected)
        .map((item) => item.capabilityId),
    ),
  );
  let expanded = $state<string[]>([]);
  let confirming = $state(false);

  let groups = $derived.by((): Group[] => {
    const byKey = new Map<string, Group>();
    for (const capability of view.capabilities) {
      if (capability.administrative || capability.required) continue;
      // Titles need not be unique, so choices are grouped by the API's ID.
      const apiId =
        capability.apiId || (capability.capabilityId.split(":")[0] ?? "");
      const key =
        capability.kind === "group"
          ? capability.capabilityId
          : `${apiId}:${areaOf(capability.capabilityId)}`;
      let group = byKey.get(key);
      if (!group) {
        group = {
          key,
          apiId,
          api: capability.apiTitle ?? apiId,
          label:
            capability.kind === "group"
              ? capability.title
              : sentence(areaOf(capability.capabilityId)),
          description:
            capability.kind === "group" ? capability.description : "",
          admin: false,
          choices: [],
        };
        byKey.set(key, group);
      }
      group.choices.push(toChoice(capability));
    }
    // Each API's choices sit together, so the same area in two APIs reads
    // apart under each API's heading.
    const result = [...byKey.values()].sort(
      (left, right) =>
        (left.api ?? "").localeCompare(right.api ?? "") ||
        (left.apiId ?? "").localeCompare(right.apiId ?? "") ||
        left.label.localeCompare(right.label),
    );
    const administration = view.capabilities.filter(
      (capability) => capability.administrative && !capability.required,
    );
    if (administration.length) {
      result.push({
        key: "administration",
        apiId: null,
        api: null,
        label: "Manage this Trellis",
        description: "Change how this Trellis installation itself is run.",
        admin: true,
        choices: administration.map(toChoice),
      });
    }
    return result;
  });

  // What the app requires has no choice: approving grants it.
  let needed = $derived(
    view.capabilities.filter((capability) => capability.required).map(toChoice),
  );
  // Required administration takes the confirmation step too.
  let selectedAdministration = $derived(
    [...needed, ...groups.flatMap((group) => group.choices)].filter(
      (choice) =>
        choice.administrative &&
        choice.available &&
        (choice.required || selected.includes(choice.id)),
    ),
  );
  let needsConfirmation = $derived(
    (view.confirmAdministration ?? false) && selectedAdministration.length > 0,
  );
  let optional = $derived(
    groups
      .flatMap((group) => group.choices)
      .filter((choice) => !choice.required && choice.available),
  );
  let blocked = $derived(needed.some((choice) => !choice.available));
  let allOptionalSelected = $derived(
    optional.every((choice) => selected.includes(choice.id)),
  );
  let appName = $derived(view.clientName ?? view.clientId);
  // Consecutive groups of one API, headed by its title when the app asks
  // across APIs. Two APIs may share a title, so a shared title also shows
  // each API's ID. Administration has a section of its own.
  let sections = $derived.by(() => {
    const result: {
      apiId: string | null;
      api: string | null;
      groups: Group[];
    }[] = [];
    for (const group of groups) {
      const last = result.at(-1);
      if (last && last.apiId === group.apiId) last.groups.push(group);
      else result.push({ apiId: group.apiId, api: group.api, groups: [group] });
    }
    return result;
  });
  let headedByApi = $derived(
    sections.filter((section) => section.apiId !== null).length > 1,
  );
  let sharedTitles = $derived(
    new Set(
      sections
        .filter((section, index) =>
          sections.some(
            (other, at) =>
              at !== index &&
              other.apiId !== null &&
              section.apiId !== null &&
              other.api === section.api,
          ),
        )
        .map((section) => section.api),
    ),
  );
  // Who is signed in, as they know themselves: a name, a username, an email.
  let signedInAs = $derived(knownAs(view));

  function setGroup(group: Group, on: boolean): void {
    const ids = group.choices
      .filter((choice) => !choice.required && choice.available)
      .map((choice) => choice.id);
    selected = on
      ? [...new Set([...selected, ...ids])]
      : selected.filter((id) => !ids.includes(id));
  }

  function groupState(group: Group): "all" | "some" | "none" {
    const ids = group.choices
      .filter((choice) => !choice.required && choice.available)
      .map((choice) => choice.id);
    const count = ids.filter((id) => selected.includes(id)).length;
    if (count === ids.length) return "all";
    return count ? "some" : "none";
  }

  function indeterminate(node: HTMLInputElement, value: boolean) {
    node.indeterminate = value;
    return {
      update(next: boolean) {
        node.indeterminate = next;
      },
    };
  }

  onMount(() => {
    // A short request is easier to review fully open.
    if (view.capabilities.length <= 6)
      expanded = groups.map((group) => group.key);
  });
</script>

{#snippet signedIn(parts: string[])}
  {#if parts.length}<p class="muted">
      Signed in as <strong>{parts[0]}</strong
      >{#if parts[1]}{" "}({parts[1]}){/if}
    </p>{/if}
{/snippet}

{#if confirmAccount}
  <main class="card narrow">
    <div class="app">
      <span class="app-icon" aria-hidden="true"
        >{appName.charAt(0).toUpperCase()}</span
      >
      <div>
        {#if view.tenantTitle}<p
            class="muted"
            data-testid="portal-tenant-badge"
          >
            {view.tenantTitle}
          </p>{/if}
        <h1>Continue to {appName}</h1>
        {@render signedIn(signedInAs)}
      </div>
    </div>
    <a
      class="button primary block"
      href={`/consent?transaction=${encodeURIComponent(transaction)}`}
      >{signedInAs.length ? `Continue as ${signedInAs[0]}` : "Continue"}</a
    >
    <SwitchAccountForm
      {csrf}
      field="transaction"
      value={transaction}
      block={true}
    />
  </main>
{:else}
  <main class="card consent">
    <div class="app">
      <span class="app-icon" aria-hidden="true"
        >{appName.charAt(0).toUpperCase()}</span
      >
      <div>
        {#if view.tenantTitle}<p
            class="muted"
            data-testid="portal-tenant-badge"
          >
            {view.tenantTitle}
          </p>{/if}
        <h1>{appName} wants to use your account</h1>
        {@render signedIn(signedInAs)}
        <SwitchAccountForm {csrf} field="transaction" value={transaction} />
      </div>
    </div>

    {#if query.get("error") === "consent_changed"}
      <p class="alert" role="alert">
        This request changed while you were reviewing it. Check it again.
      </p>
    {/if}
    {#if !view.registered}
      <p class="alert warn">
        <strong>Unverified app.</strong> Your administrator hasn't approved this app.
        Only continue if you trust it.
      </p>
    {/if}
    {#if blocked}
      <p class="alert error" role="status">
        Your account is missing access this app needs. Ask an administrator.
      </p>
    {/if}

    <form method="post" action={`/portal/approve`}>
      <input type="hidden" name="csrf" value={csrf} />
      <input type="hidden" name="transaction" value={transaction} />
      <input type="hidden" name="presentation" value={view.presentationId} />
      <!-- Submitted from state so collapsed groups still send their choices. -->
      {#each view.capabilities as capability (capability.capabilityId)}
        {#if capability.available && selected.includes(capability.capabilityId)}
          <input
            type="hidden"
            name="approved"
            value={capability.capabilityId}
          />
        {/if}
      {/each}

      <div hidden={confirming}>
        {#if needed.length}
          <div class="section-head"><h2>Approving lets it</h2></div>
          <ul class="groups">
            {#each needed as choice (choice.id)}
              <li class={["need", !choice.available && "unavailable"]}>
                <span class="choice-title"
                  >{choice.title}{#if !choice.available}<span class="tag"
                      >Not available to you</span
                    >{/if}</span
                >
                <span class="choice-desc">{choice.description}</span>
                {#if choice.members.length}<span class="choice-desc"
                    >Includes {choice.members.join(", ")}</span
                  >{/if}
              </li>
            {/each}
          </ul>
        {/if}
        {#if optional.length}
          <div class="section-head">
            <h2>
              {needed.length ? "You can also allow it to" : "Allow it to"}
            </h2>
            <button
              type="button"
              class="link"
              onclick={() => {
                const select = !allOptionalSelected;
                for (const group of groups) setGroup(group, select);
              }}>{allOptionalSelected ? "Clear all" : "Select all"}</button
            >
          </div>
        {/if}

        {#each sections as section, index (index)}
          {#if headedByApi && section.apiId !== null}<h3 class="api-name">
              {section.api}{#if sharedTitles.has(section.api)}
                <code class="api-id">{section.apiId}</code>{/if}
            </h3>{/if}
          <ul class="groups">
            {#each section.groups as group (group.key)}
              {@const state = groupState(group)}
              {@const singleRole =
                group.choices.length === 1 &&
                group.choices[0]?.id === group.key &&
                !group.choices[0].members.length}
              {@const open = !singleRole && expanded.includes(group.key)}
              {@const choosable = group.choices.some(
                (choice) => !choice.required && choice.available,
              )}
              {@const granted = group.choices.filter(
                (choice) => choice.available && selected.includes(choice.id),
              ).length}
              <li
                class={["group", group.admin && "admin"]}
                role="group"
                aria-label={group.label}
              >
                <div class="group-head">
                  <input
                    type="checkbox"
                    id={`access-${group.key}`}
                    aria-label={singleRole
                      ? group.label
                      : `Allow all: ${group.label}`}
                    checked={granted > 0 && state === "all"}
                    use:indeterminate={state === "some" ||
                      (!choosable &&
                        granted > 0 &&
                        granted < group.choices.length)}
                    disabled={!choosable}
                    onchange={(event) =>
                      setGroup(group, event.currentTarget.checked)}
                  />
                  {#if singleRole}
                    <label class="group-toggle" for={`access-${group.key}`}>
                      <span class="group-name"
                        >{group.label}<span class="group-desc"
                          >{group.choices[0]?.description}</span
                        ></span
                      >
                    </label>
                  {:else}
                    <button
                      type="button"
                      class="group-toggle"
                      aria-expanded={open}
                      onclick={() =>
                        (expanded = open
                          ? expanded.filter((key) => key !== group.key)
                          : [...expanded, group.key])}
                    >
                      <span class="group-name"
                        >{group.label}{#if group.description}<span
                            class="group-desc">{group.description}</span
                          >{/if}</span
                      >
                      <span class="count"
                        >{granted} of {group.choices.length}</span
                      >
                      <span class="chevron" aria-hidden="true"></span>
                    </button>
                  {/if}
                </div>
                {#if open}
                  <ul class="choices">
                    {#each group.choices as choice (choice.id)}
                      <li
                        class={["choice", !choice.available && "unavailable"]}
                      >
                        <input
                          id={`choice-${choice.id}`}
                          type="checkbox"
                          checked={choice.available &&
                            selected.includes(choice.id)}
                          disabled={!choice.available}
                          onchange={(event) => {
                            selected = event.currentTarget.checked
                              ? [...selected, choice.id]
                              : selected.filter((id) => id !== choice.id);
                          }}
                        />
                        <label for={`choice-${choice.id}`}>
                          <span class="choice-title"
                            >{choice.title}
                            {#if !choice.available}<span class="tag"
                                >Not available to you</span
                              >{/if}</span
                          >
                          <span class="choice-desc">{choice.description}</span>
                          {#if choice.members.length}<span class="choice-desc"
                              >Includes {choice.members.join(", ")}</span
                            >{/if}
                          {#if !choice.available && choice.administrative && !view.registered}<span
                              class="choice-desc"
                              >Only apps your administrator registered can
                              manage Trellis.</span
                            >{/if}
                        </label>
                      </li>
                    {/each}
                  </ul>
                {/if}
              </li>
            {/each}
          </ul>
        {/each}
      </div>

      {#if confirming}
        {@const shown =
          selectedAdministration.length > 4
            ? selectedAdministration.slice(0, 3)
            : selectedAdministration}
        <section
          class="alert warn administration"
          aria-labelledby="administration-title"
        >
          <h2 id="administration-title">
            Let {appName} manage this Trellis?
          </h2>
          <p>It will be able to:</p>
          <ul>
            {#each shown as choice (choice.id)}
              <li>{choice.title}</li>
            {/each}
            {#if shown.length < selectedAdministration.length}
              <li>
                <details>
                  <summary
                    >{selectedAdministration.length - shown.length} more</summary
                  >
                  {selectedAdministration
                    .slice(shown.length)
                    .map((choice) => choice.title)
                    .join(", ")}
                </details>
              </li>
            {/if}
          </ul>
          <p>Allow this only if you trust {appName}.</p>
          <input type="hidden" name="confirm_administration" value="true" />
        </section>
      {/if}

      <div class="actions">
        {#if confirming}<button
            type="button"
            onclick={() => (confirming = false)}>Back</button
          >{/if}
        <button name="decision" value="deny" type="submit" formnovalidate
          >Cancel</button
        >
        <button
          name="decision"
          value="approve"
          type="submit"
          class="primary"
          disabled={blocked}
          onclick={(event) => {
            // Administration takes a separate, explicit confirmation step.
            if (needsConfirmation && !confirming) {
              event.preventDefault();
              confirming = true;
            }
          }}>{confirming ? "Allow management" : "Allow"}</button
        >
      </div>
    </form>

    <details class="app-details">
      <summary>App details</summary>
      <dl>
        <dt>App ID</dt>
        <dd><code>{view.clientId}</code></dd>
        {#if view.redirectUri}<dt>Returns to</dt>
          <dd><code>{view.redirectUri}</code></dd>{/if}
        <dt>Status</dt>
        <dd>
          {view.registered ? "Registered by your administrator" : "Unverified"}
        </dd>
      </dl>
    </details>
  </main>
{/if}
