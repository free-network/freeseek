# freeseek: notes for agents

- **DESIGN.md is the design of record. Read it before changing anything, and update it in the
  same commit as any change to behaviour, protocols, architecture, limits, dependencies on
  libp2p-rtc or Freenet, or tests.** A change that leaves DESIGN.md describing something else
  is unfinished. Reviews check this. Keep it short: what exists and why, not a changelog.
- `cargo test --workspace` must pass, and with the `freenet` binary the ignored tests too
  (`--test ui` for the window, `--test freenet`): CI runs both. Tests run real rtc-nodes:
  `FREESEEK_RTC_NODE=<path>` uses a local libp2p-rtc build instead of the nightly. On NixOS build
  inside `nix develop`.
- The window also builds for the browser (`scripts/web.sh`; check it with `cargo clippy -p freeseek
  --lib --target wasm32-unknown-unknown`): keep `crates/app` free of anything that needs a desktop
  outside `mod desktop`.
- After any change to `crates/app/ui/` (or what feeds it), look at the result: follow
  `.agents/skills/screenshot-verify/SKILL.md`.
- Never rebuild `crates/core/contract/freeseek_contract.wasm` casually: its hash is every
  contract's key (DESIGN.md, Freenet).
- Index schema changes go through a new `rusqlite_migration` step in `crates/core/src/index.rs`.
- Anything a peer sends is untrusted: paths through `wire::safe_components`, files through
  `Index::resolve`, queries through the signature, age and rate checks in `peer.rs`.
