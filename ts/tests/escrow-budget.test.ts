// Six-invariant tests + randomized fault injection (TypeScript port).
// Run: cd ts && node --test tests/
import { test } from "node:test";
import assert from "node:assert/strict";
import { Ledger, normalizeEffect } from "../src/index.ts";

function make(): Ledger {
  const l = new Ledger(10_000, "root");
  for (const a of ["alice", "bob", "carol", "dave"]) l.registerAgent(a);
  return l;
}

function code(e: unknown): string {
  return (e as { code?: string }).code ?? "";
}

test("1 ownership partition", () => {
  const l = make();
  const r1 = l.reserve("root", "alice", 3000, "job", 0, "fx:a", "k1");
  l.dispatch(r1);
  const r2 = l.subReserve(r1, "bob", 1000, "fx:b", "k2");
  l.dispatch(r2);
  l.quarantine(r2);
  const a = l.audit();
  assert.equal(a.available + a.escrow + a.quarantine + a.spent, a.genesisTotal);
  assert.deepEqual([a.available, a.escrow, a.quarantine], [7000, 2000, 1000]);
  l.verifyInvariants();
});

test("2 ledger/effect conservation", () => {
  const l = make();
  const r = l.reserve("root", "alice", 500, "job", 0, "fx:a", "k1");
  l.dispatch(r);
  assert.throws(() => l.settle(r, 501), (e: unknown) => code(e) === "Overcharge");
  l.settle(r, 320);
  assert.equal(l.spent(), 320);
  assert.equal(l.available("root"), 10_000 - 320);
  l.verifyInvariants();
});

test("3 non-amplification", () => {
  const l = make();
  assert.throws(
    () => l.reserve("root", "alice", 10_001, "job", 0, "fx:a", "k1"),
    (e: unknown) => code(e) === "InsufficientFunds",
  );
  const r = l.reserve("root", "alice", 1000, "job", 0, "fx:a", "k1");
  l.dispatch(r);
  const c1 = l.subReserve(r, "bob", 600, "fx:b", "k2");
  assert.throws(
    () => l.subReserve(r, "carol", 401, "fx:c", "k3"),
    (e: unknown) => code(e) === "InsufficientFunds",
  );
  const c2 = l.subReserve(r, "carol", 400, "fx:c", "k3");
  l.dispatch(c1);
  l.dispatch(c2);
  l.settle(c1, 600);
  l.settle(c2, 400);
  l.settle(r, 0);
  assert.equal(l.spent(), 1000);
  const r2 = l.reserve("root", "alice", 100, "job2", 0, "fx:d", "k4");
  l.dispatch(r2);
  assert.throws(
    () => l.subReserve(r2, "root", 10, "fx:e", "k5"),
    (e: unknown) => code(e) === "DelegationCycle",
  );
  l.verifyInvariants();
});

test("4 at-most-once settlement", () => {
  const l = make();
  const r = l.reserve("root", "alice", 500, "job", 0, "fx:a", "k1");
  assert.equal(l.reserve("root", "alice", 500, "job", 0, "fx:a", "k1"), r);
  assert.equal(l.available("root"), 9500);
  l.dispatch(r);
  l.settle(r, 200);
  l.settle(r, 200);
  assert.throws(() => l.settle(r, 201), (e: unknown) => code(e) === "AlreadySettled");
  assert.throws(
    () => l.reserve("root", "bob", 100, "job", 0, " FX : A ", "fresh"),
    (e: unknown) => code(e) === "EffectAlreadySettledOrUncertain",
  );
  l.verifyInvariants();
});

test("5 late-completion safety", () => {
  const l = make();
  const r = l.reserve("root", "alice", 500, "job", 0, "fx:a", "k1");
  l.release(r);
  assert.throws(
    () => l.lateComplete(r, 500),
    (e: unknown) => code(e) === "LateCompletionRejected",
  );
  assert.equal(l.spent(), 0);
  const r2 = l.reserve("root", "alice", 700, "job", 0, "fx:b", "k2");
  l.dispatch(r2);
  const r3 = l.reserve("root", "bob", 300, "job", 0, "fx:c", "k3");
  const report = l.advanceEpoch();
  assert.deepEqual(report.quarantined, [r2]);
  assert.deepEqual(report.released, [r3]);
  l.lateComplete(r2, 650);
  assert.equal(l.spent(), 650);
  l.verifyInvariants();
});

test("6 partition confinement", () => {
  const l = make();
  const r = l.reserve("root", "alice", 800, "job", 0, "fx:a", "k1");
  l.dispatch(r);
  l.setPartition("alice", 1);
  assert.throws(
    () => l.reserve("root", "alice", 10, "job", 0, "fx:b", "k2"),
    (e: unknown) => code(e) === "PartitionConfined",
  );
  assert.throws(() => l.settle(r, 800), (e: unknown) => code(e) === "PartitionConfined");
  assert.equal(l.reservation(r)?.state, "Quarantined");
  l.healPartitions();
  l.resolveQuarantine(r, 750);
  assert.equal(l.spent(), 750);
  l.verifyInvariants();
});

test("normalizeEffect", () => {
  assert.equal(normalizeEffect("  FX : A "), "fx:a");
  assert.equal(normalizeEffect("k = v"), "k=v");
});

// Deterministic PRNG (mulberry32) for fault injection.
function rng(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

test("fault injection: invariants hold after every op", () => {
  const agents = ["root", "alice", "bob", "carol", "dave", "erin"];
  let total = 0;
  let settles = 0;
  let rejected = 0;
  for (let seed = 1; seed <= 100; seed++) {
    const rand = rng(seed * 2654435761);
    const pick = <T,>(xs: T[]): T => xs[Math.floor(rand() * xs.length)] as T;
    const l = new Ledger(50_000, "root");
    for (const a of agents.slice(1)) l.registerAgent(a);
    const ids: number[] = [];
    for (let step = 0; step < 400; step++) {
      total += 1;
      const op = Math.floor(rand() * 10);
      try {
        if (op <= 2) {
          const id = l.reserve(
            (rand() < 0.7 ? "root" : pick(agents)), pick(agents), 1 + Math.floor(rand() * 2000),
            `job-${Math.floor(rand() * 4)}`,
            rand() < 0.125 ? l.epoch - 1 : l.epoch,
            `fx:${Math.floor(rand() * 24)}`,
            rand() < 0.25 ? `k${Math.floor(rand() * 8)}` : `k${seed}-${step}`,
          );
          if (!ids.includes(id)) ids.push(id);
        } else if (op === 3 && ids.length) {
          ids.push(l.subReserve(
            pick(ids), pick(agents), 1 + Math.floor(rand() * 1000),
            `fx:sub-${Math.floor(rand() * 24)}`, `s${seed}-${step}`,
          ));
        } else if (op === 4 && ids.length) {
          const res = ids.filter((i) => l.reservation(i)?.state === "Reserved");
          l.dispatch(res.length && rand() < 0.85 ? pick(res) : pick(ids));
        } else if ((op === 5 || op === 6) && ids.length) {
          const openIds = ids.filter((i) => {
            const st = l.reservation(i)?.state;
            return st === "Dispatched" || st === "Quarantined";
          });
          const id = openIds.length && rand() < 0.85 ? pick(openIds) : pick(ids);
          const max = l.reservation(id)?.maxCharge ?? 0;
          const actual = Math.floor(rand() * (max + 50));
          if (op === 5) l.settle(id, actual);
          else l.lateComplete(id, actual);
          settles += 1;
        } else if (op === 7 && ids.length) {
          l.release(pick(ids));
        } else if (op === 8 && ids.length) {
          const id = pick(ids);
          if (rand() < 0.5) l.quarantine(id);
          else {
            const max = l.reservation(id)?.maxCharge ?? 0;
            l.resolveQuarantine(
              id, rand() < 1 / 3 ? null : Math.floor(rand() * (max + 1)),
            );
          }
        } else if (op === 9) {
          const x = rand();
          if (x < 1 / 6) l.advanceEpoch();
          else if (x < 2 / 3) l.setPartition(pick(agents), Math.floor(rand() * 3));
          else l.healPartitions();
        }
      } catch {
        rejected += 1;
      }
      l.verifyInvariants();
      const a = l.audit();
      assert.equal(a.available + a.escrow + a.quarantine + a.spent, a.genesisTotal);
    }
  }
  assert.equal(total, 40_000);
  assert.ok(settles > 500, `too few settles: ${settles}`);
  assert.ok(rejected > 500, `too few rejected: ${rejected}`);
  console.log(
    `ts fault injection: ${total} ops, ${settles} settles, ${rejected} rejected, invariants held after every op`,
  );
});
