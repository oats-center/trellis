import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  ADMIN_SCOPE_EXTENSION,
  isSystemOnlyRoute,
  parseAdminScope,
  routeUsesTenantScope,
} from "./tenant.ts";

describe("console tenant scope helpers", () => {
  it("parses trellis.adminScope.v1 from authority extensions", () => {
    const parsed = parseAdminScope({
      authorityDigest: "sha256:test",
      capabilities: [],
      actions: [],
      extensions: {
        [ADMIN_SCOPE_EXTENSION]: {
          system: false,
          tenants: {
            "krishi-dev": ["trellis.auth.v1:roles.manage"],
          },
        },
      },
    });
    assert.deepEqual(parsed, {
      system: false,
      tenants: {
        "krishi-dev": ["trellis.auth.v1:roles.manage"],
      },
    });
  });

  it("returns null when adminScope extension is absent", () => {
    assert.equal(parseAdminScope(null), null);
    assert.equal(
      parseAdminScope({
        authorityDigest: "sha256:test",
        capabilities: [],
        actions: [],
      }),
      null,
    );
  });

  it("classifies system-only and tenant-scoped routes accurately", () => {
    assert.equal(isSystemOnlyRoute("/admin/tenants"), true);
    assert.equal(isSystemOnlyRoute("/admin/sign-in/appearance"), true);
    assert.equal(isSystemOnlyRoute("/admin/roles"), false);
    assert.equal(routeUsesTenantScope("/console/admin/services"), true);
    assert.equal(routeUsesTenantScope("/console/admin/tenants"), false);
    assert.equal(routeUsesTenantScope("/console/profile"), false);
  });
});
