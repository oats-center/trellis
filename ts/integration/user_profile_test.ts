import assert from "node:assert/strict";
import { test } from "node:test";
import { codecs } from "@oatscenter/trellis/generated";
import { connectNativeClient } from "@oatscenter/trellis/native";
import { ulid } from "ulid";
import { apps } from "../../integration/fixtures/runtime/packages/runtime-trellis/index.js";
import { withTrellisRuntime } from "./_support/runtime.ts";
import { newId } from "@oatscenter/trellis";

test(
  "administrative profile CAS rolls back lifecycle edits without overwriting owner changes",
  { timeout: 180_000 },
  async () => {
    await withTrellisRuntime(async (runtime) => {
      const owner = await runtime.createUser({ name: "Original profile" });
      await runtime.grantUserCapabilities({
        user: owner,
        capabilityIds: apps.DirectoryCaller.request.requiredCapabilities,
      });
      const login = await runtime.registerClient({
        name: "Profile CAS owner",
        user: owner,
        contract: apps.DirectoryCaller.request,
      });
      const client = await connectNativeClient({
        ...login,
        request: apps.DirectoryCaller.request,
      }).orThrow();
      try {
        const userId = codecs.ulid.decode(owner.principalId);
        const loaded = (await runtime.callAdminRpc("authUsersGet", { userId }))
          .user;
        assert(loaded.account);
        const edited = (
          await client
            .usersProfileUpdate({
              displayName: "Owner's newer profile",
              email: "owner@example.com",
              expectedRevision: loaded.account.profileRevision,
              idempotencyKey: newId("idempotencyKey"),
            })
            .orThrow()
        ).user;
        await assert.rejects(
          runtime.callAdminRpc("authUsersUpdate", {
            userId,
            displayName: loaded.displayName,
            email: "stale-admin@example.com",
            enabled: false,
            expectedRevision: loaded.account.principal.revision,
            expectedProfileRevision: loaded.account.profileRevision,
            idempotencyKey: newId("idempotencyKey"),
          }),
        );
        const after = (await runtime.callAdminRpc("authUsersGet", { userId }))
          .user;
        assert(after.account);
        assert.equal(after.account.principal.enabled, true);
        assert.equal(after.displayName, edited.displayName);
        assert.equal(after.email, edited.email);
        assert.equal(
          (await client.usersResolve({}).orThrow()).user.displayName,
          edited.displayName,
        );
        await assert.rejects(
          runtime.callAdminRpc("authUsersUpdate", {
            userId,
            displayName: "Stale profile-only edit",
            enabled: true,
            expectedRevision: loaded.account.principal.revision,
            expectedProfileRevision: loaded.account.profileRevision,
            idempotencyKey: newId("idempotencyKey"),
          }),
        );
        const lifecycleInput = {
          userId,
          enabled: false,
          expectedRevision: loaded.account.principal.revision,
          idempotencyKey: newId("idempotencyKey"),
        };
        const lifecycle = (
          await runtime.callAdminRpc("authUsersUpdate", lifecycleInput)
        ).user;
        assert(lifecycle.account);
        assert.equal(lifecycle.account.principal.enabled, false);
        assert.equal(lifecycle.displayName, edited.displayName);
        assert.equal(lifecycle.email, edited.email);
        assert.deepEqual(
          (await runtime.callAdminRpc("authUsersUpdate", lifecycleInput)).user,
          lifecycle,
        );
        const current = (await runtime.callAdminRpc("authUsersGet", { userId }))
          .user;
        assert(current.account);
        const freshInput = {
          userId,
          enabled: true,
          displayName: "Fresh administrator edit",
          email: "fresh-admin@example.com",
          expectedRevision: current.account.principal.revision,
          expectedProfileRevision: current.account.profileRevision,
          idempotencyKey: newId("idempotencyKey"),
        };
        await runtime.callAdminRpc("authUsersUpdate", freshInput);
        const fresh = (await runtime.callAdminRpc("authUsersGet", { userId }))
          .user;
        assert(fresh.account);
        assert.equal(fresh.displayName, freshInput.displayName);
        assert.equal(fresh.email, freshInput.email);
        assert.equal(fresh.account.principal.enabled, true);
        for (const expectedProfileRevision of [undefined, 0n]) {
          await assert.rejects(
            runtime.callAdminRpc("authUsersUpdate", {
              userId,
              enabled: false,
              displayName: "Missing or zero profile CAS",
              expectedRevision: fresh.account.principal.revision,
              ...(expectedProfileRevision === undefined
                ? {}
                : { expectedProfileRevision }),
              idempotencyKey: newId("idempotencyKey"),
            }),
          );
        }
        const unchanged = (
          await runtime.callAdminRpc("authUsersGet", { userId })
        ).user;
        assert.equal(unchanged.displayName, fresh.displayName);
        assert.equal(unchanged.account?.principal.enabled, true);
      } finally {
        await client.connection.close();
      }
    });
  },
);

test(
  "ordinary owners update only their own durable profile with revision and replay protection",
  { timeout: 180_000 },
  async () => {
    await withTrellisRuntime(async (runtime) => {
      await using resources = new AsyncDisposableStack();
      const users = [
        await runtime.createUser({ name: "Profile owner" }),
        await runtime.createUser({ name: "Other owner" }),
      ];
      const clients = [];
      for (const user of users) {
        await runtime.grantUserCapabilities({
          user,
          capabilityIds: apps.DirectoryCaller.request.requiredCapabilities,
        });
        const login = await runtime.registerClient({
          name: "Profile application",
          user,
          contract: apps.DirectoryCaller.request,
        });
        const client = await connectNativeClient({
          ...login,
          request: apps.DirectoryCaller.request,
        }).orThrow();
        resources.defer(() => client.connection.close());
        clients.push(client);
      }
      const [alice, bob] = clients;
      const [owner, other] = users;
      assert(alice && bob && owner && other);
      const original = (await alice.usersResolve({}).orThrow()).user;
      assert(original.account);
      const input = {
        displayName: "Chosen name",
        givenName: "Alice",
        familyName: "Owner",
        email: "shared@example.com",
        userId: codecs.ulid.decode(other.principalId),
        expectedRevision: original.account.profileRevision,
        idempotencyKey: newId("idempotencyKey"),
      };
      const saved = (await alice.usersProfileUpdate(input).orThrow()).user;
      assert.equal(saved.principalId, owner.principalId);
      assert.equal(saved.displayName, "Chosen name");
      assert.equal(saved.email, "shared@example.com");
      assert.equal(saved.emailVerified, false);
      assert(saved.account);
      assert.equal(
        (await alice.usersProfileUpdate(input).orThrow()).user.account
          ?.profileRevision,
        saved.account.profileRevision,
      );
      assert(
        (
          await alice.usersProfileUpdate({
            ...input,
            displayName: "Stale overwrite",
            idempotencyKey: newId("idempotencyKey"),
          })
        ).isErr(),
      );
      assert.equal(
        (await bob.usersResolve({}).orThrow()).user.displayName,
        "Other owner",
      );
      const bobOwn = (await bob.usersResolve({}).orThrow()).user;
      assert(bobOwn.account);
      await bob
        .usersProfileUpdate({
          email: "shared@example.com",
          expectedRevision: bobOwn.account.profileRevision,
          idempotencyKey: newId("idempotencyKey"),
        })
        .orThrow();
      const found = await alice
        .usersList({ search: "SHARED@EXAMPLE" })
        .orThrow();
      assert.deepEqual(
        found.items.map((user) => user.principalId).sort(),
        users.map((user) => user.principalId).sort(),
      );
      assert(
        found.items.every(
          (user) => user.account === undefined && user.emailVerified === false,
        ),
      );
      assert.equal(
        (
          await bob
            .usersGet({ userId: codecs.ulid.decode(owner.principalId) })
            .orThrow()
        ).user.givenName,
        "Alice",
      );
      assert.equal(
        (await bob.usersList({ search: "Owner" }).orThrow()).items.filter(
          (user) => user.principalId === owner.principalId,
        ).length,
        1,
      );
      assert(
        (
          await alice.usersProfileUpdate({
            email: "changed@example.com",
            clearEmail: true,
            expectedRevision: saved.account.profileRevision,
            idempotencyKey: newId("idempotencyKey"),
          })
        ).isErr(),
      );
      // A picture comes only from an OIDC sign-in linked to the account.
      assert(
        (
          await alice.usersProfileUpdate({
            pictureProviderId: codecs.ulid.decode(`OP${ulid()}`),
            expectedRevision: saved.account.profileRevision,
            idempotencyKey: newId("idempotencyKey"),
          })
        ).isErr(),
      );
      const cleared = (
        await alice
          .usersProfileUpdate({
            clearEmail: true,
            expectedRevision: saved.account.profileRevision,
            idempotencyKey: newId("idempotencyKey"),
          })
          .orThrow()
      ).user;
      assert.equal(cleared.email, undefined);
      assert.equal(cleared.emailVerified, false);
      // Without an email or a linked provider's picture there is no photo.
      assert.equal(cleared.avatarUrl, undefined);
      assert(cleared.account);
      // A password account shows the Gravatar for any email it gives, served
      // through Trellis rather than linked to.
      const picture = (
        await alice
          .usersProfileUpdate({
            email: "owner@example.com",
            expectedRevision: cleared.account.profileRevision,
            idempotencyKey: newId("idempotencyKey"),
          })
          .orThrow()
      ).user;
      assert(picture.avatarUrl);
      assert.equal(
        new URL(picture.avatarUrl).origin,
        new URL(runtime.trellisUrl).origin,
      );
      assert(
        new URL(picture.avatarUrl).pathname.startsWith("/profile/avatars/"),
      );
      assert(!picture.avatarUrl.includes("gravatar"));
      assert.equal(picture.account?.pictureProviderId, undefined);
      const directoryPhoto = (
        await bob
          .usersGet({ userId: codecs.ulid.decode(owner.principalId) })
          .orThrow()
      ).user;
      assert(directoryPhoto.avatarUrl);
      assert.equal(directoryPhoto.account, undefined);
      assert.equal(
        (await alice.usersResolve({}).orThrow()).user.displayName,
        "Chosen name",
      );
      await Promise.all(clients.map((client) => client.connection.close()));
      await runtime.restart();
      const login = await runtime.registerClient({
        name: "Profile application",
        user: owner,
        contract: apps.DirectoryCaller.request,
      });
      const retained = await connectNativeClient({
        ...login,
        request: apps.DirectoryCaller.request,
      }).orThrow();
      resources.defer(() => retained.connection.close());
      const profile = (await retained.usersResolve({}).orThrow()).user;
      assert.equal(profile.principalId, owner.principalId);
      assert.equal(profile.displayName, "Chosen name");
      assert.equal(profile.familyName, "Owner");
      assert.equal(profile.email, "owner@example.com");
      assert(profile.avatarUrl);
    });
  },
);
