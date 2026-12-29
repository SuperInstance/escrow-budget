//! Faults: timeout -> quarantine, epoch fence, late completion, replay.
//! Run: `cargo run --example faults`.

use escrow_budget::Ledger;

fn main() {
    let mut ledger = Ledger::new(5_000, "root");
    ledger.register_agent("worker").unwrap();

    let r = ledger
        .reserve("root", "worker", 2_000, "job", 0, "fx:transcribe", "k1")
        .unwrap();
    ledger.dispatch(r).unwrap();

    // Worker goes silent. Outcome uncertain: quarantine, do NOT refund
    // (the effect may have happened) and do NOT re-dispatch (it may
    // happen twice).
    ledger.quarantine(r).unwrap();
    println!("quarantined: {} quanta locked", ledger.audit().quarantine);
    assert!(ledger
        .reserve("root", "worker", 2_000, "job", 0, "fx:transcribe", "k2")
        .is_err());

    // Coordinator fences the epoch; the quarantined reservation survives
    // the fence with its credits still locked.
    let report = ledger.advance_epoch();
    println!("epoch now {}", report.new_epoch);

    // The worker finally reports: actual charge 1,640. Late completion
    // settles from quarantine, capped at the reserved maximum.
    ledger.late_complete(r, 1_640).unwrap();
    // Duplicate report, same charge: idempotent. Different charge: error.
    ledger.late_complete(r, 1_640).unwrap();
    assert!(ledger.late_complete(r, 1_641).is_err());

    println!("spent: {}", ledger.spent());
    println!("root avail: {}", ledger.available("root").unwrap());
    ledger.verify_invariants().unwrap();
    println!("all six invariants hold");
}
