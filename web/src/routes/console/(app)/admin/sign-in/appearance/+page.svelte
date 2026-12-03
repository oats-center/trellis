<script lang="ts">
  import { onMount, untrack } from "svelte";
  import type { apis } from "$lib/trellis-apis";
  import { isErr } from "@oatscenter/result";
  import { getTrellis } from "$lib/trellis";
  import { getConsoleAuthority } from "$lib/console/authority.svelte.ts";
  import { canPerform } from "$lib/console/operations.ts";
  import { RequestScope } from "$lib/console/request_scope.ts";
  import { projectConsoleError } from "$lib/console/display_value.ts";
  import { classifyMutationError } from "$lib/console/mutation.ts";
  import { traverseAll } from "$lib/console/paging.ts";
  import {
    draftConflicts,
    rebaseDraft,
    settleConflict,
    type FormValues,
  } from "$lib/console/draft.ts";
  import DraftConflicts from "$lib/components/DraftConflicts.svelte";
  import LoadingState from "$lib/components/LoadingState.svelte";
  import Notice from "$lib/components/Notice.svelte";
  import { newId } from "@oatscenter/trellis";

  type Theme = NonNullable<apis.auth.PortalThemesGetOutput["theme"]>;
  type Palette = Theme["colors"];
  type Logo = NonNullable<Theme["logo"]>;
  type ColorName =
    | "page"
    | "surface"
    | "ink"
    | "muted"
    | "line"
    | "lineStrong"
    | "primary"
    | "primaryHover"
    | "onPrimary"
    | "soft";

  const COLORS: ReadonlyArray<readonly [ColorName, string]> = [
    ["primary", "Buttons and links"],
    ["primaryHover", "Buttons on hover"],
    ["onPrimary", "Text on buttons"],
    ["page", "Page background"],
    ["surface", "Panels"],
    ["ink", "Text"],
    ["muted", "Secondary text"],
    ["line", "Borders"],
    ["lineStrong", "Strong borders"],
    ["soft", "Highlights"],
  ];
  const LIGHT_DEFAULTS: Record<ColorName, string> = {
    page: "#f3f0e9",
    surface: "#fbfaf6",
    ink: "#2e2924",
    muted: "#776f65",
    line: "#e3ddd1",
    lineStrong: "#cfc7b8",
    primary: "#8a7550",
    primaryHover: "#7a6644",
    onPrimary: "#fffdf8",
    soft: "#efeadf",
  };
  const DARK_DEFAULTS: Record<ColorName, string> = {
    page: "#11151b",
    surface: "#1a1f27",
    ink: "#e8ebf0",
    muted: "#9ba5b3",
    line: "#2d3440",
    lineStrong: "#3e4755",
    primary: "#cfa66a",
    primaryHover: "#dcb67f",
    onPrimary: "#18120a",
    soft: "#222832",
  };
  const FORMATS: Record<string, Logo["format"]> = {
    "image/png": "png",
    "image/jpeg": "jpeg",
    "image/webp": "webp",
    "image/svg+xml": "svg",
  };
  const MIME: Record<string, string> = {
    png: "image/png",
    jpeg: "image/jpeg",
    webp: "image/webp",
    svg: "image/svg+xml",
  };

  // The form's fields, flat, so each colour is a field of its own.
  type Fields = FormValues;
  const LABELS: Record<string, string> = {
    name: "Name",
    logo: "Logo",
    title: "Sign-in heading",
    subtitle: "Sign-in subheading",
    footer: "Footer",
    stylesheet: "Custom stylesheet",
    ...Object.fromEntries(
      COLORS.flatMap(([key, label]) => [
        [`colors.${key}`, label],
        [`darkColors.${key}`, `${label} (dark mode)`],
      ]),
    ),
  };

  const trellis = getTrellis();
  const authority = getConsoleAuthority();
  const scope = new RequestScope("portal-theme");
  // "" is the theme every app uses unless it has its own.
  let target = $state("");
  let apps = $state.raw<{ clientId: string; title: string }[]>([]);
  let themed = $state.raw<Set<string>>(new Set());
  let revision = $state(0n);
  let exists = $state(false);
  let loading = $state(true);
  // The form holds the selected target's theme only after it loaded; until
  // then nothing may be saved or removed against that target.
  let loaded = $state(false);
  let saving = $state(false);
  let error = $state<string | null>(null);
  let notice = $state<string | null>(null);
  // Which target the form holds, so a reread of it keeps what was typed.
  let shownTarget = $state<string | null>(null);
  // The saved look, and the saved value each edit was typed over; see
  // $lib/console/draft.ts.
  let saved = $state.raw<Fields>({});
  let base = $state.raw<Fields>({});
  let name = $state("");
  let logo = $state.raw<Logo | null>(null);
  let colors = $state<Partial<Record<ColorName, string>>>({});
  let darkColors = $state<Partial<Record<ColorName, string>>>({});
  let title = $state("");
  let subtitle = $state("");
  let footer = $state("");
  let stylesheet = $state("");

  const installation = $derived(target === "");
  const conflicts = $derived(
    loaded ? draftConflicts({ draft: current(), base }, saved) : [],
  );
  const editable = $derived(canPerform(authority.authority, "portalThemesPut"));

  function palette(values: Partial<Record<ColorName, string>>): Palette {
    return Object.fromEntries(
      Object.entries(values).filter(([, value]) => value),
    ) as Palette;
  }

  function pick(
    source: Palette | undefined,
  ): Partial<Record<ColorName, string>> {
    const values: Partial<Record<ColorName, string>> = {};
    for (const [key] of COLORS) {
      const value = source?.[key];
      if (typeof value === "string") values[key] = value;
    }
    return values;
  }

  function fieldsOf(theme: Theme | undefined): Fields {
    const fields: Fields = {
      name: theme?.name ?? "",
      logo: theme?.logo ?? null,
      title: theme?.copy.signInTitle ?? "",
      subtitle: theme?.copy.signInSubtitle ?? "",
      footer: theme?.copy.footer ?? "",
      stylesheet: theme?.stylesheet ?? "",
    };
    const light = pick(theme?.colors);
    const dark = pick(theme?.darkColors);
    for (const [key] of COLORS) {
      fields[`colors.${key}`] = light[key] ?? "";
      fields[`darkColors.${key}`] = dark[key] ?? "";
    }
    return fields;
  }

  function current(): Fields {
    const fields: Fields = { name, logo, title, subtitle, footer, stylesheet };
    for (const [key] of COLORS) {
      fields[`colors.${key}`] = colors[key] ?? "";
      fields[`darkColors.${key}`] = darkColors[key] ?? "";
    }
    return fields;
  }

  function fill(fields: Fields): void {
    const text = (key: string) => {
      const value = fields[key];
      return typeof value === "string" ? value : "";
    };
    name = text("name");
    logo = (fields.logo ?? null) as Logo | null;
    title = text("title");
    subtitle = text("subtitle");
    footer = text("footer");
    stylesheet = text("stylesheet");
    const light: Partial<Record<ColorName, string>> = {};
    const dark: Partial<Record<ColorName, string>> = {};
    for (const [key] of COLORS) {
      if (text(`colors.${key}`)) light[key] = text(`colors.${key}`);
      if (text(`darkColors.${key}`)) dark[key] = text(`darkColors.${key}`);
    }
    colors = light;
    darkColors = dark;
  }

  // Shows `theme` as saved. With `keep`, what was typed stays, fields left
  // alone show what is saved now, and a field saved meanwhile becomes a
  // conflict; otherwise the form starts over from it.
  function show(theme: Theme | undefined, keep = false): void {
    exists = theme !== undefined;
    revision = theme?.revision ?? 0n;
    const next = fieldsOf(theme);
    const merged = keep
      ? rebaseDraft({ draft: current(), base }, next)
      : { draft: next, base: next };
    fill(merged.draft);
    base = merged.base;
    saved = next;
  }

  function settle(field: string, choice: "keep" | "take"): void {
    const settled = settleConflict(
      { draft: current(), base },
      saved,
      field,
      choice,
    );
    fill(settled.draft);
    base = settled.base;
  }

  function describe(field: string, fields: Fields): string {
    const value = fields[field];
    if (field === "logo") return value ? "A logo" : "No logo";
    if (typeof value === "string" && value) return value;
    return field.includes(".") ? "Default" : "(empty)";
  }

  async function load(): Promise<void> {
    const token = scope.begin();
    const reading = target;
    // A reread of the shown target keeps the form and what was typed in it.
    const reread = loaded && shownTarget === reading;
    if (!reread) {
      loading = true;
      loaded = false;
      shownTarget = null;
      // Never leave another target's fields and revision in the form.
      show(undefined);
    }
    error = null;
    const result = await trellis
      .portalThemesGet(reading ? { clientId: reading } : {})
      .take();
    if (!scope.isCurrent(token)) return;
    if (isErr(result)) error = projectConsoleError(result).message;
    else {
      show(result.theme, reread && shownTarget === reading);
      shownTarget = reading;
      loaded = true;
    }
    loading = false;
  }

  async function loadApps(): Promise<void> {
    const [registered, themes] = await Promise.all([
      traverseAll(async (page) => {
        const response = await trellis.oAuthClientsList({ page }).orThrow();
        return { items: response.items, cursor: response.page.nextCursor };
      }),
      traverseAll(async (page) => {
        const response = await trellis.portalThemesList({ page }).orThrow();
        return { items: response.items, cursor: response.page.nextCursor };
      }),
    ]);
    apps = registered.items
      .map((client) => ({ clientId: client.clientId, title: client.title }))
      .sort((left, right) => left.title.localeCompare(right.title));
    themed = new Set(themes.items.flatMap((theme) => theme.clientId ?? []));
  }

  async function chooseLogo(event: Event): Promise<void> {
    const file = (event.currentTarget as HTMLInputElement).files?.[0];
    if (!file) return;
    const format = FORMATS[file.type];
    if (!format) {
      error = "Choose a PNG, JPEG, WebP, or SVG image.";
      return;
    }
    if (file.size > 256 * 1024) {
      error = "Choose an image of 256 KB or less.";
      return;
    }
    const bytes = new Uint8Array(await file.arrayBuffer());
    let binary = "";
    for (const byte of bytes) binary += String.fromCharCode(byte);
    logo = { format, base64: btoa(binary) };
    error = null;
  }

  async function save(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    if (saving || !editable || !loaded || conflicts.length > 0) return;
    saving = true;
    error = null;
    notice = null;
    const result = await trellis
      .portalThemesPut({
        ...(target ? { clientId: target } : {}),
        ...(name.trim() ? { name: name.trim() } : {}),
        ...(logo ? { logo } : {}),
        ...(installation && stylesheet.trim() ? { stylesheet } : {}),
        colors: palette(colors),
        darkColors: palette(darkColors),
        copy: {
          ...(title.trim() ? { signInTitle: title.trim() } : {}),
          ...(subtitle.trim() ? { signInSubtitle: subtitle.trim() } : {}),
          ...(footer.trim() ? { footer: footer.trim() } : {}),
        },
        expectedRevision: revision,
        idempotencyKey: newId("idempotencyKey"),
      })
      .take();
    if (isErr(result)) {
      const message = projectConsoleError(result).message;
      // A refused save usually means someone changed the look meanwhile;
      // reread it so the form shows what they saved beside what was typed.
      if (classifyMutationError(result.error).kind !== "unknown") await load();
      error = message;
    } else {
      show(result.theme);
      notice = "Saved. The sign-in page shows it now.";
      void loadApps();
    }
    saving = false;
  }

  async function remove(): Promise<void> {
    if (saving || !exists || !loaded) return;
    saving = true;
    error = null;
    notice = null;
    const result = await trellis
      .portalThemesDelete({
        ...(target ? { clientId: target } : {}),
        expectedRevision: revision,
        idempotencyKey: newId("idempotencyKey"),
      })
      .take();
    if (isErr(result)) {
      const message = projectConsoleError(result).message;
      // A refused removal means the look changed since it was read; show it
      // as it is now, keeping what was typed.
      if (classifyMutationError(result.error).kind !== "unknown") await load();
      error = message;
    } else {
      show(undefined);
      notice = installation
        ? "Removed. The sign-in page uses the Trellis look again."
        : "Removed. This app uses the look every app shares.";
      void loadApps();
    }
    saving = false;
  }

  onMount(() => {
    void loadApps();
    return () => scope.dispose();
  });

  $effect(() => {
    void target;
    untrack(() => void load());
  });
</script>

{#snippet swatches(
  values: Partial<Record<ColorName, string>>,
  defaults: Record<ColorName, string>,
)}
  <div class="grid gap-3 sm:grid-cols-2">
    {#each COLORS as [key, label] (key)}
      <div class="flex items-center gap-3">
        <input
          type="color"
          class="h-9 w-12 cursor-pointer rounded border border-base-300"
          aria-label={label}
          value={values[key] ?? defaults[key]}
          oninput={(event) => (values[key] = event.currentTarget.value)}
        />
        <span class="flex-1 text-sm"
          >{label}
          {#if !values[key]}<span class="text-base-content/50">· default</span
            >{/if}</span
        >
        {#if values[key]}<button
            type="button"
            class="btn btn-ghost btn-xs"
            onclick={() => delete values[key]}>Reset</button
          >{/if}
      </div>
    {/each}
  </div>
{/snippet}

<section class="space-y-5">
  <label class="trellis-field max-w-md"
    ><span class="trellis-field-label">Applies to</span><select
      class="select w-full"
      bind:value={target}
      disabled={saving}
      ><option value="">Every app</option>
      {#each apps as app (app.clientId)}<option value={app.clientId}
          >{app.title}{themed.has(app.clientId) ? " · customized" : ""}</option
        >{/each}</select
    >{#if !installation}<span class="trellis-field-help"
        >Anything left empty uses the look every app shares.</span
      >{/if}</label
  >
  {#if notice}<Notice variant="success">{notice}</Notice>{/if}
  {#if error}<Notice variant="warning">{error}</Notice>{/if}
  {#if loading}<LoadingState
      label="Loading the sign-in page"
    />{:else if !loaded}<button
      class="btn btn-ghost"
      onclick={() => void load()}>Try again</button
    >{:else}
    <form class="trellis-section max-w-2xl space-y-6 p-5" onsubmit={save}>
      <fieldset class="space-y-4" disabled={saving || !editable}>
        <label class="trellis-field"
          ><span class="trellis-field-label">Name</span><input
            class="input w-full"
            maxlength="64"
            placeholder="Trellis"
            aria-describedby="theme-name-help"
            bind:value={name}
          /></label
        ><span id="theme-name-help" class="trellis-field-help -mt-3 block"
          >Shown in the header and the browser tab.</span
        >
        <div class="trellis-field">
          <span class="trellis-field-label">Logo</span>
          <div class="flex items-center gap-4">
            {#if logo}<img
                class="h-10 max-w-40 object-contain"
                alt="Current logo"
                src={`data:${MIME[logo.format]};base64,${logo.base64}`}
              />{/if}
            <input
              type="file"
              class="file-input file-input-sm"
              accept="image/png,image/jpeg,image/webp,image/svg+xml"
              onchange={(event) => void chooseLogo(event)}
            />
            {#if logo}<button
                type="button"
                class="btn btn-ghost btn-sm"
                onclick={() => (logo = null)}>Remove logo</button
              >{/if}
          </div>
        </div>
        <label class="trellis-field"
          ><span class="trellis-field-label">Sign-in heading</span><input
            class="input w-full"
            maxlength="120"
            placeholder="Sign in"
            bind:value={title}
          /></label
        >
        <label class="trellis-field"
          ><span class="trellis-field-label">Sign-in subheading</span><input
            class="input w-full"
            maxlength="280"
            bind:value={subtitle}
          /></label
        >
        <label class="trellis-field"
          ><span class="trellis-field-label">Footer</span><input
            class="input w-full"
            maxlength="500"
            placeholder="Support contact, for example"
            bind:value={footer}
          /></label
        >
        <div class="space-y-3">
          <span class="trellis-field-label">Colours</span>
          {@render swatches(colors, LIGHT_DEFAULTS)}
        </div>
        <details class="space-y-3">
          <summary class="cursor-pointer text-sm font-medium"
            >Dark mode colours</summary
          >
          <div class="pt-3">{@render swatches(darkColors, DARK_DEFAULTS)}</div>
        </details>
        <div class="space-y-2" data-testid="appearance-contrast-preview">
          <span class="trellis-field-label">Live contrast preview</span>
          <div class="grid gap-3 sm:grid-cols-2">
            {#each [{ label: "Light", palette: { ...LIGHT_DEFAULTS, ...colors } }, { label: "Dark", palette: { ...DARK_DEFAULTS, ...darkColors } }] as preview (preview.label)}
              {@const hexToLum = (hex: string) => {
                const clean = hex.replace("#", "");
                if (!/^[0-9a-fA-F]{6}$/.test(clean)) return 0;
                const [r, g, b] = [0, 2, 4].map((i) => {
                  const v = parseInt(clean.slice(i, i + 2), 16) / 255;
                  return v <= 0.03928
                    ? v / 12.92
                    : ((v + 0.055) / 1.055) ** 2.4;
                });
                return 0.2126 * r + 0.7152 * g + 0.0722 * b;
              }}
              {@const ratio = (a: string, b: string) => {
                const l1 = hexToLum(a);
                const l2 = hexToLum(b);
                return (Math.max(l1, l2) + 0.05) / (Math.min(l1, l2) + 0.05);
              }}
              {@const textRatio = ratio(
                preview.palette.ink,
                preview.palette.surface,
              )}
              {@const btnRatio = ratio(
                preview.palette.onPrimary,
                preview.palette.primary,
              )}
              <div
                class="rounded-box border p-4"
                style:background-color={preview.palette.page}
                style:border-color={preview.palette.line}
              >
                <div
                  class="rounded-box border p-4"
                  style:background-color={preview.palette.surface}
                  style:border-color={preview.palette.line}
                  style:color={preview.palette.ink}
                >
                  <div
                    class="text-xs font-semibold uppercase tracking-wide"
                    style:color={preview.palette.muted}
                  >
                    {preview.label}
                  </div>
                  <div class="mt-1 text-base font-semibold">
                    {name.trim() || "Trellis"}
                  </div>
                  <p class="mt-1 text-xs" style:color={preview.palette.muted}>
                    {subtitle.trim() || "Sign in to continue"}
                  </p>
                  <div
                    class="mt-3 inline-block rounded px-3 py-1.5 text-xs font-medium"
                    style:background-color={preview.palette.primary}
                    style:color={preview.palette.onPrimary}
                  >
                    Sign in
                  </div>
                  <div class="mt-3 flex flex-wrap gap-2 text-[11px]">
                    <span
                      class="badge badge-xs {textRatio >= 4.5
                        ? 'badge-success'
                        : 'badge-warning'}"
                    >
                      Text {textRatio.toFixed(1)}:1
                    </span>
                    <span
                      class="badge badge-xs {btnRatio >= 4.5
                        ? 'badge-success'
                        : 'badge-warning'}"
                    >
                      Button {btnRatio.toFixed(1)}:1
                    </span>
                  </div>
                </div>
              </div>
            {/each}
          </div>
        </div>
        {#if installation}<details>
            <summary class="cursor-pointer text-sm font-medium"
              >Custom stylesheet</summary
            >
            <textarea
              class="textarea mt-3 h-40 w-full font-mono text-sm"
              maxlength="65536"
              bind:value={stylesheet}
            ></textarea>
          </details>{/if}
      </fieldset>
      {#if conflicts.length > 0}<DraftConflicts
          conflicts={conflicts.map((field) => ({
            field,
            label: LABELS[field] ?? field,
            mine: describe(field, current()),
            saved: describe(field, saved),
          }))}
          disabled={saving}
          onsettle={settle}
        />{/if}
      {#if editable}<div
          class="flex flex-wrap justify-between gap-2 border-t border-base-300 pt-4"
        >
          <div>
            {#if exists && canPerform(authority.authority, "portalThemesDelete")}<button
                type="button"
                class="btn btn-outline btn-error"
                disabled={saving}
                onclick={() => void remove()}>Remove customization</button
              >{/if}
          </div>
          <button
            class="btn btn-primary"
            disabled={saving || conflicts.length > 0}>Save</button
          >
        </div>{/if}
    </form>
  {/if}
</section>
