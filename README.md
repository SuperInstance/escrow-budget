# escrow-budget

**Fault-tolerant budget conservation in distributed multi-agent delegation.**

When agents delegate work to other agents, each delegation spends from a
shared budget — API credits, compute, money. The failure modes are not
arithmetic; they are *distributed-systems* failure modes: a worker times
out after doing the work, a coordinator retries and pays twice, a network
partition lets both sides spend the same credits, a stale completion
arrives after the budget was refunded and re-spent. This crate implements
a mechanism that makes those faults unable to create, destroy, or
double-spend budget.

Implemented from the mechanism described in:

> Zhu & Wang, "Fault-Tolerant Budget Conservation in Distributed
> Multi-Agent Delegation", 2026, arXiv:2610.00349.

No public reference implementation accompanied the paper at the time of
writing (verified by search). This is an independent implementation of
the described mechanism in three languages — Rust (the reference),
[Python](python/), and [TypeScript](ts/) — with identical semantics and
the same six-invariant test suite in each.

## The mechanism in one page

**Quantized credits.** The budget is an integer number of quanta, minted
once at genesis to a root agent. No floats, no rounding drift, and after
genesis no operation creates or destroys a quantum. Every quantum is
always in exactly one of four buckets: an agent's `available` balance, a
reservation's `escrow`, a reservation's `quarantine`, or `spent`.

**Exclusive escrow, reserved before dispatch.** Delegation never starts
with "go do this, bill me later." The sender first escrows the effect's
*maximum charge* into a reservation that only that delegation can draw
on. The reservation is bound to a tuple:

```
(lineage, epoch, normalized effect, max charge, receiver, idempotency key)
```

Each element of the tuple kills a fault class:

- *lineage* scopes replay detection to one delegation tree;
- *epoch* lets a coordinator fence a whole generation of delegations —
  undispatched reservations release, dispatched ones quarantine, and
  stale-epoch work is inadmissible;
- *normalized effect* (`" FX : A "` ≡ `"fx:a"`) means a settled or
  uncertain effect cannot be re-dispatched under a cosmetic respelling;
- *max charge* caps settlement — overcharge is not checked, it is
  *unrepresentable*, because settlement draws only from the escrow;
- *receiver* plus the agent chain makes delegation cycles detectable;
- *idempotency key* makes retries return the original reservation
  instead of escrowing twice (and key reuse with different parameters
  is a conflict, not a silent second spend).

**Delegation DAG.** A receiver sub-delegates by carving child
reservations out of its own escrow — never adding to it — so a subtree's
total settled charge cannot exceed its root grant. Children must close
before the parent settles; refunds flow bottom-up.

**Quarantine of uncertain effects.** The dangerous moment is "dispatched,
outcome unknown": refunding risks paying twice when the completion
arrives; settling risks paying for work never done; re-dispatching risks
executing the effect twice. So uncertain reservations are *quarantined*:
credits locked, effect blocked from re-reservation in its lineage, until
evidence resolves it — `Some(actual)` settles (remainder refunded),
`None` (proof the effect never happened) releases in full.

**Late completions are safe by construction.** A completion report for a
quarantined reservation settles from quarantine, capped at the maximum.
For a settled reservation, an identical report is an idempotent no-op
and a conflicting one is an error. For a released reservation, the
report is rejected and moves nothing — refunded credits are never spent
a second time.

**Partition confinement.** Agents carry a partition id. Cross-partition
delegation is refused, and settlement attempted across a cut quarantines
the reservation instead of settling. Healing the partition does not
auto-resolve anything: a healed network does not prove an effect's
outcome.

### State machine

```text
           reserve            dispatch
  (none) ----------> Reserved ---------> Dispatched
                       |                    |   |
                       | release            |   | settle(actual <= max)
                       v                    v   v
                    Released           Quarantined -> Settled
                                         (uncertain)   ^
                       epoch fence / partition / timeout |
                    Dispatched --------------------------+
```

## The six invariants

`Ledger::verify_invariants()` (Rust) / `verify_invariants()` (Python) /
`verifyInvariants()` (TypeScript) checks all six against live state:

1. **Ownership partition** — `sum(available) + sum(escrow) +
   sum(quarantine) + spent == genesis`, always.
2. **Ledger/effect conservation** — `spent` equals the sum of settled
   effects' actual charges; each actual ≤ its reserved maximum.
3. **Non-amplification** — no operation creates credits; child escrows
   are carved from the parent grant; a subtree never settles more than
   its root reservation.
4. **At-most-once settlement** — a reservation settles at most once;
   duplicate settlement is idempotent if identical, an error if not.
5. **Late-completion safety** — completions after release, settlement,
   or an epoch fence cannot spend refunded or spent credits.
6. **Partition confinement** — no delegation or settlement crosses a
   partition cut; in-flight cross-cut effects are quarantined.

## Usage (Rust)

```rust
use escrow_budget::Ledger;

let mut ledger = Ledger::new(10_000, "root");
ledger.register_agent("alice").unwrap();
ledger.register_agent("bob").unwrap();

// Reserve BEFORE dispatch: 4,000 quanta escrowed for alice's grant.
let grant = ledger
    .reserve("root", "alice", 4_000, "report-job", 0, "fx:report", "k-root")
    .unwrap();
ledger.dispatch(grant).unwrap();

// Alice sub-delegates out of her escrow (carved, never added).
let research = ledger
    .sub_reserve(grant, "bob", 1_500, "fx:research", "k-bob")
    .unwrap();
ledger.dispatch(research).unwrap();
ledger.settle(research, 1_120).unwrap(); // 380 refunds into alice's escrow
ledger.settle(grant, 900).unwrap();      // alice's own charge

assert_eq!(ledger.spent(), 2_020);
ledger.verify_invariants().unwrap();
```

Uncertainty, epochs, and partitions:

```rust
use escrow_budget::Ledger;

let mut ledger = Ledger::new(5_000, "root");
ledger.register_agent("worker").unwrap();
let r = ledger
    .reserve("root", "worker", 2_000, "job", 0, "fx:transcribe", "k1")
    .unwrap();
ledger.dispatch(r).unwrap();

// Worker silent after dispatch -> quarantine (do not refund, do not retry).
ledger.quarantine(r).unwrap();
// Coordinator fences the generation.
let report = ledger.advance_epoch();
let _ = report.new_epoch;
// Worker finally reports -> settles from quarantine, capped at max.
ledger.late_complete(r, 1_640).unwrap();
ledger.verify_invariants().unwrap();
```

Full runnable versions: [`examples/delegation.rs`](examples/delegation.rs),
[`examples/faults.rs`](examples/faults.rs).

### Python

```python
from escrow_budget import Ledger

ledger = Ledger(10_000, "root")
ledger.register_agent("worker")
r = ledger.reserve("root", "worker", 300, "job-1", 0, "summarize: report.pdf", "idem-1")
ledger.dispatch(r)
ledger.settle(r, 212)
assert ledger.available("root") == 9_788
ledger.verify_invariants()
```

### TypeScript

```ts
import { Ledger } from "./src/index.ts";

const ledger = new Ledger(10_000, "root");
ledger.registerAgent("worker");
const r = ledger.reserve("root", "worker", 300, "job-1", 0, "summarize: report.pdf", "idem-1");
ledger.dispatch(r);
ledger.settle(r, 212);
ledger.verifyInvariants();
```

## Running the tests

```sh
cargo test --all-targets            # Rust: invariant + fault-injection suite
cd python && python3 -m unittest discover -s tests -v
cd ts && node --test tests/*.test.ts   # zero deps; Node >= 22.6 type-stripping
```

## Design notes and honest limits

- **Single-writer ledger.** Every mutation takes `&mut self` (Rust) or is
  a plain method call (Python/TypeScript). A distributed deployment
  serializes operations through its own consensus/ordering layer; this
  library provides the *rules* that make retries, fences, and partition
  cuts safe once operations are ordered. It is not itself a consensus
  protocol, a network transport, or a persistence layer.
- **Quarantine resolution needs evidence from outside.** The ledger can
  lock uncertain credits forever; deciding `Some(actual)` vs `None`
  requires the deployment's own proof (worker attestation, effect log,
  operator decision). That is deliberate: guessing is how budgets leak.
- **Effect normalization is syntactic**, not semantic: `"fx:a"` and
  `"fx:b"` are different effects even if a human knows they alias.
  Callers must canonicalize effect identity before reserving.
- **Amounts are `u64` quanta** (Rust) / integers (Python) / JS numbers
  (TypeScript — keep totals below 2^53 there).

## Verdict: does the mechanism hold?

Measured with deterministic randomized fault injection — valid operations
mixed with duplicate settlements, conflicting re-settlements, late
completions, replays under fresh idempotency keys, overcharge attempts,
stale-epoch reservations, epoch fences, partitions and heals, quarantine
and resolution — re-verifying all six invariants **after every
operation**:

| Port | Operations | Settlements | Fault ops rejected | Invariant violations |
|------|-----------:|------------:|-------------------:|---------------------:|
| Rust | 100,000 (200 seeds × 500) | 4,376 | 57,747 | 0 |
| Python | 40,000 (100 seeds × 400) | 2,326 | 24,088 | 0 |
| TypeScript | 40,000 (100 seeds × 400) | 2,202 | 24,564 | 0 |

The six invariants held under fault injection in all three ports, with
the ownership-partition identity (`available + escrow + quarantine +
spent == genesis`) asserted separately after every operation as a
cross-check on `verify_invariants` itself.

**What could not be reproduced:** the paper's own evaluation. With no
public reference implementation and no published workload traces
available to us, we could not re-run the authors' experiments or compare
against their numbers; the fault-injection results above are ours, on
our generator, and validate the mechanism's invariants — not any
throughput, latency, or overhead claim. The distributed-systems claims
(partition behaviour under real network cuts, coordinator failover) are
modelled here as state-machine rules over a serialized operation log;
they are not validated on a real multi-node deployment. Where the paper's
description left a choice open (exact effect-normalization rules,
whether healing auto-resolves quarantine — we chose no), we documented
our choice above rather than guessing silently.

## License

MIT. See [LICENSE](LICENSE).
