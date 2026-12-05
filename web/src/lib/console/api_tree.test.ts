import assert from "node:assert/strict";
import test from "node:test";
import { ancestorPaths, buildActionTree } from "./api_tree.ts";

test("builds nested dotted-namespace tree with accurate counts", () => {
  const tree = buildActionTree([
    { kind: "rpc", name: "Sherpa.Admin.Devices.Analysis.Images.Reveal" },
    { kind: "rpc", name: "Sherpa.Admin.Devices.Analysis.Images.List" },
    { kind: "event", name: "Sherpa.Admin.Devices.Updated" },
    { kind: "rpc", name: "Health" },
  ]);

  assert.equal(tree.totalCount, 4);
  assert.equal(tree.leaves.length, 1);
  assert.equal(tree.leaves[0].leafName, "Health");
  assert.equal(tree.branches.length, 1);

  const sherpa = tree.branches[0];
  assert.equal(sherpa.segment, "Sherpa");
  assert.equal(sherpa.totalCount, 3);

  const admin = sherpa.branches[0];
  assert.equal(admin.path, "Sherpa.Admin");
  const devices = admin.branches[0];
  assert.equal(devices.path, "Sherpa.Admin.Devices");
  assert.equal(devices.leaves[0].leafName, "Updated");

  const images = devices.branches[0].branches[0];
  assert.equal(images.path, "Sherpa.Admin.Devices.Analysis.Images");
  assert.deepEqual(
    images.leaves.map((leaf) => leaf.leafName),
    ["List", "Reveal"],
  );
});

test("computes ancestor branch paths for auto-expansion", () => {
  assert.deepEqual(ancestorPaths("Sherpa.Admin.Devices.Reveal"), [
    "Sherpa",
    "Sherpa.Admin",
    "Sherpa.Admin.Devices",
  ]);
  assert.deepEqual(ancestorPaths("Health"), []);
});
