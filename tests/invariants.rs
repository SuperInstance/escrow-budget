//! One named test per invariant, plus deterministic randomized fault
//! injection. The fault injector mixes valid operations with the faults
//! the mechanism exists to survive — duplicate settlement, late
//! completion, replay under fresh idempotency keys, overcharge attempts,
//! epoch fences, partitions and heals, quarantine and resolution — and
//! re-verifies all six invariants after every single operation.

use escrow_budget::{normalize_effect, Error, Ledger, ReservationState};

fn ledger_with_agents() -> Ledger {
    let mut l = Ledger::new(10_000, "root");
    for a in ["alice", "bob", "carol", "dave"] {
        l.register_agent(a).unwrap();
    }
    l
}

#[test]
fn invariant_1_ownership_partition() {
    let mut l = ledger_with_agents();
    let r1 = l
        .reserve("root", "alice", 3_000, "job", 0, "fx:a", "k1")
        .unwrap();
    l.dispatch(r1).unwrap();
    let r2 = l.sub_reserve(r1, "bob", 1_000, "fx:b", "k2").unwrap();
    l.dispatch(r2).unwrap();
    l.quarantine(r2).unwrap();
    let a = l.audit();
    assert_eq!(
        a.available + a.escrow + a.quarantine + a.spent,
        a.genesis_total
    );
    assert_eq!(a.available, 7_000);
    assert_eq!(a.escrow, 2_000);
    assert_eq!(a.quarantine, 1_000);
    l.verify_invariants().unwrap();
}

#[test]
fn invariant_2_ledger_effect_conservation() {
    let mut l = ledger_with_agents();
    let r = l
        .reserve("root", "alice", 500, "job", 0, "fx:a", "k1")
        .unwrap();
    l.dispatch(r).unwrap();
    // Overcharge is impossible: actual is capped by the escrowed maximum.
    assert!(matches!(l.settle(r, 501), Err(Error::Overcharge { .. })));
    l.settle(r, 320).unwrap();
    assert_eq!(l.spent(), 320);
    assert_eq!(l.available("root"), Some(10_000 - 320));
    l.verify_invariants().unwrap();
}

#[test]
fn invariant_3_non_amplification() {
    let mut l = ledger_with_agents();
    // Cannot reserve more than available.
    assert!(matches!(
        l.reserve("root", "alice", 10_001, "job", 0, "fx:a", "k1"),
        Err(Error::InsufficientFunds { .. })
    ));
    let r = l
        .reserve("root", "alice", 1_000, "job", 0, "fx:a", "k1")
        .unwrap();
    l.dispatch(r).unwrap();
    // Children are carved from the parent grant, never added to it.
    let c1 = l.sub_reserve(r, "bob", 600, "fx:b", "k2").unwrap();
    assert!(matches!(
        l.sub_reserve(r, "carol", 401, "fx:c", "k3"),
        Err(Error::InsufficientFunds { .. })
    ));
    let c2 = l.sub_reserve(r, "carol", 400, "fx:c", "k3").unwrap();
    l.dispatch(c1).unwrap();
    l.dispatch(c2).unwrap();
    l.settle(c1, 600).unwrap();
    l.settle(c2, 400).unwrap();
    // Parent escrow is fully consumed by children; it can settle at 0.
    l.settle(r, 0).unwrap();
    assert_eq!(l.spent(), 1_000);
    // Delegation cycles are rejected.
    let r2 = l
        .reserve("root", "alice", 100, "job2", 0, "fx:d", "k4")
        .unwrap();
    l.dispatch(r2).unwrap();
    assert!(matches!(
        l.sub_reserve(r2, "root", 10, "fx:e", "k5"),
        Err(Error::DelegationCycle(_))
    ));
    l.verify_invariants().unwrap();
}

#[test]
fn invariant_4_at_most_once_settlement() {
    let mut l = ledger_with_agents();
    let r = l
        .reserve("root", "alice", 500, "job", 0, "fx:a", "k1")
        .unwrap();
    // Idempotent reserve: same key + same parameters, no double escrow.
    let r_again = l
        .reserve("root", "alice", 500, "job", 0, "fx:a", "k1")
        .unwrap();
    assert_eq!(r, r_again);
    assert_eq!(l.available("root"), Some(9_500));
    // Same key, different parameters: conflict.
    assert!(matches!(
        l.reserve("root", "alice", 501, "job", 0, "fx:a", "k1"),
        Err(Error::IdempotencyConflict(_))
    ));
    l.dispatch(r).unwrap();
    l.settle(r, 200).unwrap();
    // Identical duplicate settle: idempotent no-op.
    l.settle(r, 200).unwrap();
    assert_eq!(l.spent(), 200);
    // Conflicting duplicate settle: error, nothing moves.
    assert!(matches!(
        l.settle(r, 201),
        Err(Error::AlreadySettled { .. })
    ));
    assert_eq!(l.spent(), 200);
    // Replay of the settled effect under a fresh key is rejected, even
    // with cosmetic respelling (normalization).
    assert!(matches!(
        l.reserve("root", "bob", 100, "job", 0, " FX : A ", "fresh-key"),
        Err(Error::EffectAlreadySettledOrUncertain(_))
    ));
    l.verify_invariants().unwrap();
}

#[test]
fn invariant_5_late_completion_safety() {
    let mut l = ledger_with_agents();
    // Released before dispatch: late completion cannot spend the refund.
    let r = l
        .reserve("root", "alice", 500, "job", 0, "fx:a", "k1")
        .unwrap();
    l.release(r).unwrap();
    assert_eq!(l.available("root"), Some(10_000));
    assert!(matches!(
        l.late_complete(r, 500),
        Err(Error::LateCompletionRejected(_))
    ));
    assert_eq!(l.spent(), 0);
    assert_eq!(l.available("root"), Some(10_000));

    // Epoch fence: dispatched work is quarantined, undispatched released.
    let r2 = l
        .reserve("root", "alice", 700, "job", 0, "fx:b", "k2")
        .unwrap();
    l.dispatch(r2).unwrap();
    let r3 = l
        .reserve("root", "bob", 300, "job", 0, "fx:c", "k3")
        .unwrap();
    let report = l.advance_epoch();
    assert_eq!(report.new_epoch, 1);
    assert_eq!(report.quarantined, vec![r2]);
    assert_eq!(report.released, vec![r3]);
    // Stale-epoch reservations are inadmissible.
    assert!(matches!(
        l.reserve("root", "alice", 10, "job", 0, "fx:d", "k4"),
        Err(Error::StaleEpoch { .. })
    ));
    // Late completion settles from quarantine, capped at the maximum.
    assert!(matches!(
        l.late_complete(r2, 701),
        Err(Error::Overcharge { .. })
    ));
    l.late_complete(r2, 650).unwrap();
    assert_eq!(l.spent(), 650);
    assert_eq!(l.available("root"), Some(10_000 - 650));
    l.verify_invariants().unwrap();
}

#[test]
fn invariant_6_partition_confinement() {
    let mut l = ledger_with_agents();
    let r = l
        .reserve("root", "alice", 800, "job", 0, "fx:a", "k1")
        .unwrap();
    l.dispatch(r).unwrap();
    // Network cut: alice is partitioned away.
    l.set_partition("alice", 1).unwrap();
    // No new cross-partition delegation.
    assert!(matches!(
        l.reserve("root", "alice", 10, "job", 0, "fx:b", "k2"),
        Err(Error::PartitionConfined)
    ));
    // Settlement across the cut quarantines instead of settling.
    assert!(matches!(l.settle(r, 800), Err(Error::PartitionConfined)));
    assert_eq!(
        l.reservation(r).unwrap().state,
        ReservationState::Quarantined
    );
    assert_eq!(l.spent(), 0);
    // While uncertain, the effect cannot be re-reserved in this lineage.
    l.heal_partitions();
    assert!(matches!(
        l.reserve("root", "bob", 800, "job", 0, "fx:a", "k3"),
        Err(Error::EffectAlreadySettledOrUncertain(_))
    ));
    // Healing does not auto-resolve; explicit resolution settles it once.
    l.resolve_quarantine(r, Some(750)).unwrap();
    assert_eq!(l.spent(), 750);
    assert_eq!(l.available("root"), Some(10_000 - 750));
    l.verify_invariants().unwrap();
}

#[test]
fn quarantine_resolution_proof_of_no_effect() {
    let mut l = ledger_with_agents();
    let r = l
        .reserve("root", "alice", 400, "job", 0, "fx:a", "k1")
        .unwrap();
    l.dispatch(r).unwrap();
    // Dispatched reservations cannot simply be released.
    assert!(matches!(l.release(r), Err(Error::InvalidTransition { .. })));
    l.quarantine(r).unwrap();
    l.resolve_quarantine(r, None).unwrap();
    assert_eq!(l.available("root"), Some(10_000));
    assert_eq!(l.spent(), 0);
    // Effect is admissible again after proof it never happened.
    let r2 = l
        .reserve("root", "alice", 400, "job", 0, "fx:a", "k2")
        .unwrap();
    l.dispatch(r2).unwrap();
    l.settle(r2, 400).unwrap();
    l.verify_invariants().unwrap();
}

#[test]
fn normalize_effect_collides_cosmetic_variants() {
    assert_eq!(normalize_effect("  FX : A "), "fx:a");
    assert_eq!(
        normalize_effect("Summarize   Report.PDF"),
        "summarize report.pdf"
    );
    assert_eq!(normalize_effect("k = v"), "k=v");
}

/// Deterministic xorshift64* PRNG — zero-dependency property testing.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

#[test]
fn fault_injection_invariants_hold() {
    // 200 seeds x 500 operations = 100,000 fault-injected operations,
    // invariants re-verified after every one.
    let agents = ["root", "alice", "bob", "carol", "dave", "erin"];
    let mut total_ops = 0u64;
    let mut settles = 0u64;
    let mut quarantines = 0u64;
    let mut faults_rejected = 0u64;
    for seed in 1..=200u64 {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let mut l = Ledger::new(50_000, "root");
        for a in &agents[1..] {
            l.register_agent(a).unwrap();
        }
        let mut ids: Vec<u64> = Vec::new();
        for counter in 1..=500u64 {
            total_ops += 1;
            let op = rng.below(12);
            let result: Result<(), Error> = (|| {
                match op {
                    0..=2 => {
                        // Reserve (sometimes replaying an effect / key).
                        let sender = if rng.below(10) < 7 {
                            "root"
                        } else {
                            agents[rng.below(agents.len() as u64) as usize]
                        };
                        let receiver = agents[rng.below(agents.len() as u64) as usize];
                        let amount = 1 + rng.below(2_000);
                        let lineage = format!("job-{}", rng.below(4));
                        let effect = format!("fx:{}", rng.below(24));
                        let key = if rng.below(4) == 0 {
                            format!("k{}", rng.below(8)) // deliberate key reuse
                        } else {
                            format!("k{counter}")
                        };
                        let epoch = if rng.below(8) == 0 {
                            l.epoch().wrapping_sub(1) // stale epoch fault
                        } else {
                            l.epoch()
                        };
                        match l.reserve(sender, receiver, amount, &lineage, epoch, &effect, &key) {
                            Ok(id) => {
                                if !ids.contains(&id) {
                                    ids.push(id);
                                }
                                Ok(())
                            }
                            Err(e) => Err(e),
                        }
                    }
                    3 => {
                        // Sub-delegate from a random reservation.
                        if ids.is_empty() {
                            return Ok(());
                        }
                        let parent = ids[rng.below(ids.len() as u64) as usize];
                        let receiver = agents[rng.below(agents.len() as u64) as usize];
                        let amount = 1 + rng.below(1_000);
                        let effect = format!("fx:sub-{}", rng.below(24));
                        match l.sub_reserve(
                            parent,
                            receiver,
                            amount,
                            &effect,
                            &format!("s{counter}"),
                        ) {
                            Ok(id) => {
                                ids.push(id);
                                Ok(())
                            }
                            Err(e) => Err(e),
                        }
                    }
                    4 => {
                        if ids.is_empty() {
                            return Ok(());
                        }
                        let reserved: Vec<u64> = ids
                            .iter()
                            .copied()
                            .filter(|i| {
                                l.reservation(*i).map(|r| r.state)
                                    == Some(ReservationState::Reserved)
                            })
                            .collect();
                        if !reserved.is_empty() && rng.below(100) < 85 {
                            l.dispatch(reserved[rng.below(reserved.len() as u64) as usize])
                        } else {
                            l.dispatch(ids[rng.below(ids.len() as u64) as usize])
                        }
                    }
                    5 | 6 => {
                        // Settle / late-complete, sometimes overcharging or
                        // duplicating with a conflicting amount.
                        if ids.is_empty() {
                            return Ok(());
                        }
                        let open: Vec<u64> = ids
                            .iter()
                            .copied()
                            .filter(|i| {
                                matches!(
                                    l.reservation(*i).map(|r| r.state),
                                    Some(ReservationState::Dispatched)
                                        | Some(ReservationState::Quarantined)
                                )
                            })
                            .collect();
                        let id = if !open.is_empty() && rng.below(100) < 85 {
                            open[rng.below(open.len() as u64) as usize]
                        } else {
                            ids[rng.below(ids.len() as u64) as usize]
                        };
                        let max = l.reservation(id).map(|r| r.max_charge).unwrap_or(0);
                        let actual = rng.below(max + 50);
                        let r = if op == 5 {
                            l.settle(id, actual)
                        } else {
                            l.late_complete(id, actual)
                        };
                        if r.is_ok() {
                            settles += 1;
                        }
                        r
                    }
                    7 => {
                        if ids.is_empty() {
                            return Ok(());
                        }
                        l.release(ids[rng.below(ids.len() as u64) as usize])
                    }
                    8 => {
                        if ids.is_empty() {
                            return Ok(());
                        }
                        let r = l.quarantine(ids[rng.below(ids.len() as u64) as usize]);
                        if r.is_ok() {
                            quarantines += 1;
                        }
                        r
                    }
                    9 => {
                        if ids.is_empty() {
                            return Ok(());
                        }
                        let id = ids[rng.below(ids.len() as u64) as usize];
                        let max = l.reservation(id).map(|r| r.max_charge).unwrap_or(0);
                        let actual = if rng.below(3) == 0 {
                            None
                        } else {
                            Some(rng.below(max + 1))
                        };
                        l.resolve_quarantine(id, actual)
                    }
                    10 => {
                        // Partition / heal fault.
                        if rng.below(2) == 0 {
                            let a = agents[rng.below(agents.len() as u64) as usize];
                            l.set_partition(a, rng.below(3))
                        } else {
                            l.heal_partitions();
                            Ok(())
                        }
                    }
                    _ => {
                        if rng.below(3) == 0 {
                            l.advance_epoch();
                        } else {
                            l.heal_partitions();
                        }
                        Ok(())
                    }
                }
            })();
            if result.is_err() {
                faults_rejected += 1;
            }
            l.verify_invariants()
                .unwrap_or_else(|e| panic!("seed {seed} op {op}: {e}"));
            let a = l.audit();
            assert_eq!(
                a.available + a.escrow + a.quarantine + a.spent,
                a.genesis_total,
                "ownership partition broken at seed {seed}"
            );
            assert!(a.spent <= a.genesis_total, "non-amplification broken");
        }
    }
    // The injector must actually exercise the interesting paths; these
    // floors keep the test honest if the generator is ever changed.
    assert_eq!(total_ops, 100_000);
    assert!(settles > 1_000, "too few settles: {settles}");
    assert!(quarantines > 100, "too few quarantines: {quarantines}");
    assert!(
        faults_rejected > 1_000,
        "too few rejected faults: {faults_rejected}"
    );
    println!(
        "fault injection: {total_ops} ops, {settles} settles, \
         {quarantines} quarantines, {faults_rejected} fault ops rejected, \
         invariants held after every op"
    );
}
