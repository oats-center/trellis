import assert from "node:assert/strict";
import test from "node:test";
import {
  classifyScope,
  inferWorkspaceLabel,
  isSystemIdentifier,
  matchesScopeFilter,
} from "./scope.ts";

test("classifies built-in trellis services, APIs, and capabilities as system", () => {
  assert.equal(isSystemIdentifier("trellis.auth@v1"), true);
  assert.equal(isSystemIdentifier("trellis.jobs.v1:jobs.read"), true);
  assert.equal(isSystemIdentifier("platform"), true);
  assert.equal(isSystemIdentifier("jobsRuntime"), true);
  assert.equal(isSystemIdentifier("Jobs runtime"), true);
  assert.equal(isSystemIdentifier("eventsRuntime"), true);
  assert.equal(isSystemIdentifier("healthRuntime"), true);
  assert.equal(isSystemIdentifier("trellis.events.v1"), true);
});

test("classifies domain services, APIs, and capabilities as domain", () => {
  assert.equal(isSystemIdentifier("krishi.sherpa@v1"), false);
  assert.equal(isSystemIdentifier("krishi.workspace.v1:farms.read"), false);
  assert.equal(isSystemIdentifier("billing"), false);
  assert.equal(classifyScope("sherpa", "krishi.sherpa@v1"), "domain");
  assert.equal(classifyScope("Platform", "trellis.platform@v1"), "system");
});

test("matchesScopeFilter handles all, domain, and system", () => {
  assert.equal(matchesScopeFilter("domain", "all"), true);
  assert.equal(matchesScopeFilter("system", "all"), true);
  assert.equal(matchesScopeFilter("domain", "domain"), true);
  assert.equal(matchesScopeFilter("system", "domain"), false);
  assert.equal(matchesScopeFilter("system", "system"), true);
});

test("inferWorkspaceLabel picks dominant non-system prefix", () => {
  assert.equal(
    inferWorkspaceLabel([
      "trellis.auth@v1",
      "krishi.sherpa@v1",
      "krishi.billing@v1",
      "krishi.workspace@v1",
    ]),
    "Krishi",
  );
  assert.equal(
    inferWorkspaceLabel(["trellis.auth@v1", "trellis.jobs@v1"]),
    "Workspace",
  );
});
