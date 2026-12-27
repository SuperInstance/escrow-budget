//! Delegation DAG: root grants alice a sub-budget; alice sub-delegates
//! to bob and carol; refunds flow bottom-up; the subtree cannot exceed
//! the root grant. Run: `cargo run --example delegation`.

use escrow_budget::Ledger;

fn main() {
    let mut ledger = Ledger::new(10_000, "root");
    for a in ["alice", "bob", "carol"] {
        ledger.register_agent(a).unwrap();
    }

    // Pre-dispatch reservation: 4,000 quanta escrowed before alice runs.
    let grant = ledger
        .reserve(
            "root",
            "alice",
            4_000,
            "report-job",
            0,
            "fx:report",
            "k-root",
        )
        .unwrap();
    ledger.dispatch(grant).unwrap();

    // Alice sub-delegates out of her escrow (carved, never added).
    let research = ledger
        .sub_reserve(grant, "bob", 1_500, "fx:research", "k-bob")
        .unwrap();
    let writing = ledger
        .sub_reserve(grant, "carol", 1_500, "fx:writing", "k-carol")
        .unwrap();
    ledger.dispatch(research).unwrap();
    ledger.dispatch(writing).unwrap();

    ledger.settle(research, 1_120).unwrap(); // 380 refunds into alice's escrow
    ledger.settle(writing, 1_500).unwrap();
    // Alice's own coordination charge comes out of what remains.
    ledger.settle(grant, 900).unwrap();

    let audit = ledger.audit();
    println!("spent:      {}", audit.spent); // 1120 + 1500 + 900 = 3520
    println!("root avail: {}", ledger.available("root").unwrap());
    assert_eq!(audit.spent, 3_520);
    ledger.verify_invariants().unwrap();
    println!("all six invariants hold");
}
