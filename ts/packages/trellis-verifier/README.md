# @oatscenter/trellis-verifier

Optional Node-API accelerator for signatures on inbound Trellis session requests (including Live credit), Live provider messages and Transfer DATA. Install the matching version alongside `@oatscenter/trellis` with stable Rust, Cargo and a native linker available. The install script compiles the locked Rust sources locally. If install scripts are disabled, allow the package to build and run `npm rebuild @oatscenter/trellis-verifier`.

Set `TRELLIS_VERIFIER=native` before starting Node. The SDK requires the module at startup in this mode. Omit the variable or choose `wasm` for the default. Browsers always use WASM. Each proof is checked once by the selected verifier. Authorization policy and authority validation stay in the SDK.

## Live DATA signing

Set `TRELLIS_LIVE_SIGNER=native` in a Node provider to use the Rust Ed25519 signer for Live DATA. This choice is independent of verification. Use the default Node crypto signer by leaving the variable unset or setting it to `default`.

Native signing gives the module access to the ephemeral session seed. It imports the key when that session first signs DATA and reuses it across observations. Signing and verification operate on the same domain-separated digests as the default SDK. Control signatures stay on their normal path. An error from the selected signer fails the publication.
