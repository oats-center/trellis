# Trellis Console — DESIGN.md

The local design contract for the Console (`web/`) and the OAuth portal
(`portal/`). Read it before changing UI, layout, styling, or copy.

## Who we design for

System administrators and Trellis users doing focused work: checking whether
things are healthy, finding a user or device, approving access, fixing what is
broken. They know their organisation and their systems. They do not think in
Trellis internals: contract IDs, capability atoms, bindings, delegations,
generations, revisions, or ULIDs.

Before designing a page, answer:

1. Why did the person come here? What question or task brought them?
2. What do they need to see first to answer it?
3. What will they do next, and is that action one obvious step away?

Design the page around those answers, not around the shape of the API.

## Language

- Use plain words for things people recognise: **Users, Roles, Apps, Connected
  apps, Services, Devices, APIs, Sessions, Jobs, Events, Health.**
- Never show raw capability IDs (`trellis.auth@v1::capabilityGrantsGrant`),
  revisions, generations, digests, or internal state names in primary UI.
  Show the human title. Put exact identifiers in a details disclosure or a copy
  button when someone needs them for support or scripting.
- The APIs pages are reference for people building on Trellis: action names,
  type names, and API IDs are their content, shown as code, with each
  description beside them.
- Show names, not IDs. When a record only has an ID, show a short, copyable
  form and work toward giving it a name. Names need not be unique: records
  that share one show their IDs beneath it, and lists key rows by ID.
- No explanatory prose blocks. A page gets at most one short subtitle. If a
  control needs a paragraph to be understood, redesign the control.
- Write copy as plain, short sentences: "You haven't allowed the Console to see
  users." not "Trellis could not reach the requested capability."
- Errors say what happened and what to do. Technical detail goes behind
  "Details".

## Choosing the presentation

Pick the form that fits the task. Tables are one tool, not the default.

- **Table**: many similar records that people scan, sort, and filter (users,
  services, sessions, events).
- **List with detail panel**: review queues and anything where one item is
  examined at a time (device activation review, job inspection).
- **Summary cards and small charts**: the Overview and other "is everything
  OK?" questions. Each metric shows its value, its trend, and links to where
  to act.
- **Grouped choices**: permission and access decisions. Group by what a person
  recognises (Users, Devices, Jobs), show counts, expand for detail.
- **Form**: creating or editing one thing. One column, labelled fields, the
  primary action at the bottom.

Keep one clear primary area per page. Avoid dashboards of equally weighted
boxes, and never show an empty frame where an empty state belongs.

## Layout

- **Sidebar** (light, same tone as the page): logo at the top; unlabeled
  primary group (Overview, Health, Events, Jobs, Sessions); then **Access**
  (Users, Roles, Apps) and **Platform** (Services, Devices,
  APIs, Sign-in, Resources, Diagnostics, Audit). Account sits at the bottom. The
  active item is a filled primary pill.
- **Top bar**: search field, connection status pill, theme toggle, avatar menu.
- **Workspace**: a slightly lighter panel with a rounded top-left corner.
- **Page header**: optional small uppercase eyebrow, large title, one-line
  subtitle, primary action on the right ("+ New user").
- **Filters** sit in one row above the content: search on the left, dropdown
  filters and segmented tabs (All / Active / Disabled) next to it.
- **Narrow screens** (below `sm`): in a table, the data wins over labels. Mark
  the name cell and its header `trellis-primary`; that cell takes the row's
  width and its text wraps. Hide secondary columns (`hidden sm:table-cell`)
  and repeat what still matters in a muted line under the name. Status stays
  in its column through `StatusBadge compact` or `HealthStatus compact`: the
  ordinary state shrinks to a dot whose word only screen readers hear, and
  other states keep their word. Hide decorative row icons and visually hide
  header text over a dot column. Row actions stay in the "⋯" menu. Desktop
  layout does not change.

## Visual style

Warm, calm, and quiet. Colour communicates state and the primary action,
nothing else.

| Token        | Light     | Dark      | Use                              |
| ------------ | --------- | --------- | -------------------------------- |
| base-200     | `#f3f0e9` | `#11151b` | page, sidebar                    |
| base-100     | `#fbfaf6` | `#1a1f27` | panels, inputs                   |
| base-300     | `#e3ddd1` | `#2d3440` | borders                          |
| base-content | `#2e2924` | `#e8ebf0` | text                             |
| primary      | `#8a7550` | `#cfa66a` | primary buttons, active nav      |
| success      | `#4f7a3f` | `#79c99b` | healthy, active                  |
| warning      | `#b8862a` | `#f78b38` | degraded, pending                |
| error        | `#a33d31` | `#f2837a` | failed, destructive              |
| info         | `#3f6283` | `#80b4ee` | neutral highlights ("On demand") |

- Dark pairs cool ink neutrals with the bronze primary. Its warning is orange,
  not amber, so a warning never reads as the primary colour.
- A state word keeps its own colour. When something is on but not working,
  keep "On" green and state the problem beside it with a warning icon and a
  short sentence; do not recolour the state word.

- Light or dark follows the device by default. The top-bar toggle cycles
  System, Light, and Dark; its name and tooltip state the current mode. The
  choice is saved in `localStorage` under `trellis.theme` and applied before
  the first paint. The Portal, its server-rendered pages, and the Console's
  sign-in pages read the same key, so the choice carries over when they share
  an origin; otherwise they follow the device.
- Radii: panels `0.75rem`, fields and buttons `0.5rem`, badges `0.375rem`.
- Borders over shadows. No gradients, glass, or decorative imagery.
- Type: Inter or system sans. Page title 2rem semibold; section titles 1rem
  semibold; body 0.875–0.9375rem; muted text at ~65% opacity.
- Monospace only for values people copy: IDs, codes, subjects.
- The logo is the leaf mark (`art/trellis-mark.svg`) with the "Trellis"
  wordmark.

## Status

- Health is a coloured dot plus a word (● Healthy, ● Degraded, ● Offline).
- Lifecycle state (Active, Disabled, Archived, On demand, Pending) is a soft
  tinted badge.
- Never rely on colour alone. Keep administrative state, runtime health, and
  authority separate: an enabled service is not necessarily healthy.
- Preserve unknown values neutrally instead of mapping them to a reassuring
  default.

## Access and permissions

- Users and service accounts share a single role picker. Show custom roles
  and API roles by name, with descriptions and included roles. Keep selections
  across searches. Author custom roles and app preapproval from API roles.
- People choose what an app may do. Ask at the level they understand: groups
  such as "Users" or "Jobs", with detail available on expansion.
- When an app asks across APIs, each API's choices sit under its title. Two
  APIs can share a title, so choices are grouped by API ID, and a shared title
  shows each API's ID beneath it.
- When something isn't allowed, show a calm "Not allowed yet" state with a
  **Change access** action — not an error banner.
- Hide navigation for areas the user cannot use at all.

## Loading

- From the sign-in callback until the shell can show, the Console draws one
  loading screen with the logo on the page background. Reserve room for
  a spinner and show it only after three seconds of waiting for a connection
  or reconnection. Page reads and actions use text without a spinner.
- The shell appears whole, with its navigation and header filled in. It does
  not appear empty and fill in piece by piece.
- Pages load their data in parallel and show one loading state, not a
  sequence of them.
- When sign-in can't finish, the Console stops on one page: what happened,
  the server's reference when it gave one, the exact reason behind
  "Details", and a "Sign in again" button. It never reloads on its own to
  retry, and a tab leaves for sign-in by itself at most three times in 30 seconds.
- Portal pages arrive with what they show (sign-in methods, the consent
  request, the theme), so a form never moves when something loads.

## Data correctness

- A page of results is not a total; label counts with their scope ("Showing
  1–10").
- A missing or forbidden exact target shows an unavailable state with actions
  disabled; never silently select another record.
- Keep large integers, revisions, and timestamps exact when displayed; use the
  shared display helpers so `bigint` and byte values survive copy and search.

## Interaction

- Primary action: filled primary button. Secondary: outline. Tertiary: ghost
  or link.
- Destructive actions are red, named for what they do ("Disable device"), and
  confirm with the record's name.
- Row actions live in a trailing "⋯" menu.
- Subtle hover, visible focus rings, no heavy animation, keyboard operable.
