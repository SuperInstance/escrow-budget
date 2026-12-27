"""Six-invariant tests + randomized fault injection (Python port).

Run: cd python && python3 -m unittest discover -s tests -v
"""

import os
import random
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from escrow_budget import (  # noqa: E402
    AlreadySettled,
    DelegationCycle,
    EffectAlreadySettledOrUncertain,
    EscrowError,
    InsufficientFunds,
    Ledger,
    Overcharge,
    PartitionConfined,
    ReservationState,
    normalize_effect,
)


def make():
    ledger = Ledger(10_000, "root")
    for a in ["alice", "bob", "carol", "dave"]:
        ledger.register_agent(a)
    return ledger


class Invariants(unittest.TestCase):
    def test_1_ownership_partition(self):
        l = make()
        r1 = l.reserve("root", "alice", 3000, "job", 0, "fx:a", "k1")
        l.dispatch(r1)
        r2 = l.sub_reserve(r1, "bob", 1000, "fx:b", "k2")
        l.dispatch(r2)
        l.quarantine(r2)
        a = l.audit()
        self.assertEqual(a.available + a.escrow + a.quarantine + a.spent,
                         a.genesis_total)
        self.assertEqual((a.available, a.escrow, a.quarantine), (7000, 2000, 1000))
        l.verify_invariants()

    def test_2_conservation(self):
        l = make()
        r = l.reserve("root", "alice", 500, "job", 0, "fx:a", "k1")
        l.dispatch(r)
        with self.assertRaises(Overcharge):
            l.settle(r, 501)
        l.settle(r, 320)
        self.assertEqual(l.spent, 320)
        self.assertEqual(l.available("root"), 10_000 - 320)
        l.verify_invariants()

    def test_3_non_amplification(self):
        l = make()
        with self.assertRaises(InsufficientFunds):
            l.reserve("root", "alice", 10_001, "job", 0, "fx:a", "k1")
        r = l.reserve("root", "alice", 1000, "job", 0, "fx:a", "k1")
        l.dispatch(r)
        c1 = l.sub_reserve(r, "bob", 600, "fx:b", "k2")
        with self.assertRaises(InsufficientFunds):
            l.sub_reserve(r, "carol", 401, "fx:c", "k3")
        c2 = l.sub_reserve(r, "carol", 400, "fx:c", "k3")
        l.dispatch(c1)
        l.dispatch(c2)
        l.settle(c1, 600)
        l.settle(c2, 400)
        l.settle(r, 0)
        self.assertEqual(l.spent, 1000)
        r2 = l.reserve("root", "alice", 100, "job2", 0, "fx:d", "k4")
        l.dispatch(r2)
        with self.assertRaises(DelegationCycle):
            l.sub_reserve(r2, "root", 10, "fx:e", "k5")
        l.verify_invariants()

    def test_4_at_most_once(self):
        l = make()
        r = l.reserve("root", "alice", 500, "job", 0, "fx:a", "k1")
        self.assertEqual(r, l.reserve("root", "alice", 500, "job", 0, "fx:a", "k1"))
        self.assertEqual(l.available("root"), 9500)
        l.dispatch(r)
        l.settle(r, 200)
        l.settle(r, 200)  # idempotent
        with self.assertRaises(AlreadySettled):
            l.settle(r, 201)
        with self.assertRaises(EffectAlreadySettledOrUncertain):
            l.reserve("root", "bob", 100, "job", 0, " FX : A ", "fresh")
        l.verify_invariants()

    def test_5_late_completion(self):
        l = make()
        r = l.reserve("root", "alice", 500, "job", 0, "fx:a", "k1")
        l.release(r)
        with self.assertRaises(EscrowError):
            l.late_complete(r, 500)
        self.assertEqual(l.spent, 0)
        r2 = l.reserve("root", "alice", 700, "job", 0, "fx:b", "k2")
        l.dispatch(r2)
        r3 = l.reserve("root", "bob", 300, "job", 0, "fx:c", "k3")
        report = l.advance_epoch()
        self.assertEqual(report.quarantined, [r2])
        self.assertEqual(report.released, [r3])
        l.late_complete(r2, 650)
        self.assertEqual(l.spent, 650)
        l.verify_invariants()

    def test_6_partition_confinement(self):
        l = make()
        r = l.reserve("root", "alice", 800, "job", 0, "fx:a", "k1")
        l.dispatch(r)
        l.set_partition("alice", 1)
        with self.assertRaises(PartitionConfined):
            l.reserve("root", "alice", 10, "job", 0, "fx:b", "k2")
        with self.assertRaises(PartitionConfined):
            l.settle(r, 800)
        self.assertEqual(l.reservation(r).state, ReservationState.QUARANTINED)
        l.heal_partitions()
        l.resolve_quarantine(r, 750)
        self.assertEqual(l.spent, 750)
        l.verify_invariants()

    def test_normalize(self):
        self.assertEqual(normalize_effect("  FX : A "), "fx:a")
        self.assertEqual(normalize_effect("k = v"), "k=v")


class FaultInjection(unittest.TestCase):
    def test_randomized_faults(self):
        agents = ["root", "alice", "bob", "carol", "dave", "erin"]
        total = settles = rejected = 0
        for seed in range(1, 101):
            rng = random.Random(seed)
            l = Ledger(50_000, "root")
            for a in agents[1:]:
                l.register_agent(a)
            ids = []
            for step in range(400):
                total += 1
                op = rng.randrange(10)
                try:
                    if op <= 2:
                        rid = l.reserve(
                            "root" if rng.random() < 0.7 else rng.choice(agents), rng.choice(agents),
                            rng.randint(1, 2000), f"job-{rng.randrange(4)}",
                            l.epoch if rng.randrange(8) else l.epoch - 1,
                            f"fx:{rng.randrange(24)}",
                            f"k{rng.randrange(8)}" if rng.randrange(4) == 0
                            else f"k{seed}-{step}")
                        if rid not in ids:
                            ids.append(rid)
                    elif op == 3 and ids:
                        ids.append(l.sub_reserve(
                            rng.choice(ids), rng.choice(agents),
                            rng.randint(1, 1000), f"fx:sub-{rng.randrange(24)}",
                            f"s{seed}-{step}"))
                    elif op == 4 and ids:
                        res = [i for i in ids if l.reservation(i).state
                               is ReservationState.RESERVED]
                        l.dispatch(rng.choice(res) if res and rng.random() < 0.85
                                   else rng.choice(ids))
                    elif op in (5, 6) and ids:
                        open_ids = [i for i in ids if l.reservation(i).state
                                    in (ReservationState.DISPATCHED,
                                        ReservationState.QUARANTINED)]
                        rid = rng.choice(open_ids) if open_ids and rng.random() < 0.85 \
                            else rng.choice(ids)
                        mx = l.reservation(rid).max_charge
                        (l.settle if op == 5 else l.late_complete)(
                            rid, rng.randint(0, mx + 50))
                        settles += 1
                    elif op == 7 and ids:
                        l.release(rng.choice(ids))
                    elif op == 8 and ids:
                        rid = rng.choice(ids)
                        if rng.randrange(2):
                            l.quarantine(rid)
                        else:
                            mx = l.reservation(rid).max_charge
                            l.resolve_quarantine(
                                rid, None if rng.randrange(3) == 0
                                else rng.randint(0, mx))
                    elif op == 9:
                        if rng.randrange(6) == 0:
                            l.advance_epoch()
                        elif rng.randrange(2):
                            l.set_partition(rng.choice(agents), rng.randrange(3))
                        else:
                            l.heal_partitions()
                except EscrowError:
                    rejected += 1
                l.verify_invariants()
                a = l.audit()
                self.assertEqual(
                    a.available + a.escrow + a.quarantine + a.spent,
                    a.genesis_total)
        self.assertEqual(total, 40_000)
        self.assertGreater(settles, 500)
        self.assertGreater(rejected, 500)
        print(f"python fault injection: {total} ops, {settles} settles, "
              f"{rejected} rejected, invariants held after every op")


if __name__ == "__main__":
    unittest.main()
