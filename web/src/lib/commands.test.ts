import assert from "node:assert/strict";
import { test } from "node:test";
import { buildCommandIndex } from "./commands.ts";
import { CONSOLE_OPERATIONS } from "./console/operations.ts";
import { getVisibleNavSections, type Authority } from "./control-panel.ts";
import { apis } from "./trellis-apis.ts";

function authorityWith(
  capabilities: string[],
  operations: (keyof typeof CONSOLE_OPERATIONS)[] = [],
): Authority {
  return {
    authorityDigest: "test-digest",
    capabilities: capabilities.map((capabilityId) => ({
      capabilityId,
      identityGeneration: "1",
      consentRevision: "1",
    })),
    actions: operations.map((name) => {
      const op = CONSOLE_OPERATIONS[name];
      return {
        apiId: op.api,
        action: {
          kind: op.surface === "feed" ? "live" : op.surface,
          name: op.name,
          direction: op.action,
        },
      };
    }),
  };
}

test("unprivileged members do not see admin preset views in the command index", () => {
  const member = authorityWith([]);
  const nav = getVisibleNavSections(member);
  const entries = buildCommandIndex(nav, member);

  assert.equal(
    entries.some((entry) => entry.href.startsWith("/admin")),
    false,
  );
  assert.ok(entries.some((entry) => entry.href === "/profile"));
});

test("sign-in appearance preset requires portalThemesGet even when Sign-in nav is visible", () => {
  const settingsOnly = authorityWith(
    ["trellis.auth.v1:platform.manage"],
    ["signInSettingsGet"],
  );
  const settingsNav = getVisibleNavSections(settingsOnly);
  const settingsEntries = buildCommandIndex(settingsNav, settingsOnly);

  assert.ok(settingsEntries.some((entry) => entry.href === "/admin/sign-in"));
  assert.equal(
    settingsEntries.some((entry) => entry.href === "/admin/sign-in/appearance"),
    false,
  );

  const themed = authorityWith(
    ["trellis.auth.v1:platform.manage"],
    ["signInSettingsGet", "portalThemesGet", "jobsQuery", "eventsQuery"],
  );
  const themedNav = getVisibleNavSections(themed);
  const themedEntries = buildCommandIndex(themedNav, themed);

  assert.ok(
    themedEntries.some((entry) => entry.href === "/admin/sign-in/appearance"),
  );
  assert.ok(themedEntries.some((entry) => entry.id === "view:jobs:action"));
  assert.ok(
    themedEntries.some((entry) => entry.id === "view:events:exceptions"),
  );
  assert.ok(
    themedEntries.some((entry) => entry.id === "view:sessions:connections"),
  );
  assert.equal(
    themedEntries.some((entry) =>
      apis.jobs.API.identity ? false : entry.id === "nonexistent",
    ),
    false,
  );
});
