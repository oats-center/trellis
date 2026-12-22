import { copyFile, mkdir, writeFile } from "node:fs/promises";
import { resolvePackageBuildVersion } from "../../tools/package_build/release_build_version.ts";
import config from "./package.json" with { type: "json" };

// Stage only portable sources. Never ship a developer's compiled module.
const source = "../../../crates/protocol-wasm";
for (const dir of ["node", "src"])
  await mkdir(`npm/rust/${dir}`, { recursive: true });
for (const file of [
  "node/Cargo.toml",
  "node/Cargo.lock",
  "node/build.rs",
  "node/lib.rs",
  "src/proof.rs",
]) {
  await copyFile(`${source}/${file}`, `npm/rust/${file}`);
}
for (const file of ["README.md", "compile.js"])
  await copyFile(file, `npm/${file}`);
await writeFile(
  "npm/package.json",
  JSON.stringify(
    {
      ...config,
      version: resolvePackageBuildVersion(config.version),
      exports: "./proof.node",
      files: [
        "compile.js",
        "rust/node/Cargo.toml",
        "rust/node/Cargo.lock",
        "rust/node/*.rs",
        "rust/src/proof.rs",
      ],
      scripts: { install: "node compile.js" },
      publishConfig: { access: "public" },
      repository: {
        type: "git",
        url: "git+https://github.com/oats-center/trellis.git",
      },
    },
    null,
    2,
  ) + "\n",
);
