# Claim-debt payment — escrow-budget 0.1.1 (2026-12-28)

Debt (from escrow-governor's `docs/CLAIM-AUDIT.md`): the 0.1.0 README
claims a TypeScript port in `ts/` with its own six-invariant suite and
a verdict row of 40,000 / 2,202 / 24,564 / 0, but the published .crate
contained no `ts/` at all (`Cargo.toml` excluded `ts/**`).

Payment, by shipping the port: the TypeScript port exists in the
SuperInstance/escrow-budget GitHub repo (`ts/package.json`,
`ts/src/index.ts`, `ts/tests/escrow-budget.test.ts`). It was recovered
from that repo, is included in this release, and the `ts/**` packaging
exclusion is removed, so the published artifact now contains the port
the README describes.

Evidence (all run 2026-12-28, before packaging):
- TypeScript: `node --test tests/*.test.ts` (Node 24) — 8/8 pass;
  fault injection reproduced the claimed row EXACTLY:
  40,000 ops, 2,202 settles, 24,564 rejected, 0 violations.
- Rust: `cargo test --all-targets` — 9/9 pass.
- Python: `python3 -m unittest discover -s tests` — 8 tests OK;
  40,000 / 2,326 / 24,088 reproduced.

Minor audit item fixed in the same release: README usage snippet 2
(quarantine / epoch fence / late completion) used an undefined `r`;
it is now a self-contained runnable snippet mirroring
`examples/faults.rs`.

Re-audit after payment: every port the README claims (Rust, Python,
TypeScript) is present in the published artifact, and each verdict-table
row is reproduced by the suite that ships with it.
