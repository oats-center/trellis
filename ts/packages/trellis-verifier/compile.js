import { execFileSync } from "node:child_process";
import { copyFileSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const target = mkdtempSync(join(tmpdir(), "trellis-verifier-"));
try {
  const output = execFileSync(
    "cargo",
    [
      "build",
      "--release",
      "--locked",
      "--manifest-path",
      "rust/node/Cargo.toml",
      "--target-dir",
      target,
      "--message-format=json-render-diagnostics",
    ],
    {
      cwd: import.meta.dirname,
      encoding: "utf8",
      stdio: ["ignore", "pipe", "inherit"],
    },
  );
  const library = output
    .trim()
    .split("\n")
    .map((line) => JSON.parse(line))
    .find(
      (event) =>
        event.reason === "compiler-artifact" &&
        event.target.name === "trellis_node_verifier" &&
        event.target.kind.includes("cdylib"),
    );
  const binary = library?.filenames.find((file) =>
    /\.(so|dylib|dll)$/.test(file),
  );
  if (!binary) throw new Error("Cargo did not build the Trellis Node verifier");
  copyFileSync(binary, join(import.meta.dirname, "proof.node"));
} finally {
  rmSync(target, { recursive: true, force: true });
}
