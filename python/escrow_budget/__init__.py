"""Fault-tolerant budget conservation in distributed multi-agent delegation.

Python port of the Rust ``escrow-budget`` crate, implementing the mechanism
described in Zhu & Wang, "Fault-Tolerant Budget Conservation in Distributed
Multi-Agent Delegation", 2026, arXiv:2610.00349 (independent implementation;
no public reference repo accompanied the paper).

Exclusive quantized escrow credits move through a delegation DAG via
pre-dispatch reservation bound to (lineage, epoch, normalized effect, max
charge, receiver, idempotency key). Uncertain effects are quarantined.
Six invariants: ownership partition, ledger/effect conservation,
non-amplification, at-most-once settlement, late-completion safety,
partition confinement. See the repository README for the textbook tour.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from enum import Enum
from typing import Dict, List, Optional, Set, Tuple

__all__ = [
    "Ledger",
    "Reservation",
    "ReservationState",
    "Audit",
    "EpochReport",
    "EscrowError",
    "normalize_effect",
]

__version__ = "0.1.0"


class EscrowError(Exception):
    """Base class for all ledger errors. Error paths do not mutate state,
    except partition-confined settlement, which quarantines (the safe state)."""


class UnknownAgent(EscrowError):
    pass


class DuplicateAgent(EscrowError):
    pass


class UnknownReservation(EscrowError):
    pass


class InvalidAmount(EscrowError):
    pass


class InsufficientFunds(EscrowError):
    pass


class StaleEpoch(EscrowError):
    pass


class IdempotencyConflict(EscrowError):
    pass


class EffectAlreadySettledOrUncertain(EscrowError):
    pass


class DelegationCycle(EscrowError):
    pass


class PartitionConfined(EscrowError):
    pass


class InvalidTransition(EscrowError):
    pass


class Overcharge(EscrowError):
    pass


class OpenChildren(EscrowError):
    pass


class AlreadySettled(EscrowError):
    pass


class LateCompletionRejected(EscrowError):
    pass


class InvariantViolated(EscrowError):
    pass


class ReservationState(Enum):
    RESERVED = "Reserved"
    DISPATCHED = "Dispatched"
    QUARANTINED = "Quarantined"
    SETTLED = "Settled"
    RELEASED = "Released"

    @property
    def is_terminal(self) -> bool:
        return self in (ReservationState.SETTLED, ReservationState.RELEASED)

    @property
    def is_open(self) -> bool:
        return not self.is_terminal


def normalize_effect(raw: str) -> str:
    """Trim, lowercase, collapse whitespace, drop spaces around ':'/'='."""
    out = re.sub(r"\s+", " ", raw.strip().lower())
    return out.replace(" : ", ":").replace(" = ", "=").strip()


@dataclass
class Reservation:
    id: int
    sender: str
    receiver: str
    lineage: str
    epoch: int
    effect: str
    max_charge: int
    escrow_remaining: int
    idempotency_key: str
    parent: Optional[int]
    chain: List[str]
    state: ReservationState = ReservationState.RESERVED
    settled_charge: Optional[int] = None


@dataclass
class Audit:
    genesis_total: int
    available: int
    escrow: int
    quarantine: int
    spent: int
    settled_effects: int
    quarantined_reservations: int


@dataclass
class EpochReport:
    new_epoch: int
    released: List[int] = field(default_factory=list)
    quarantined: List[int] = field(default_factory=list)


class Ledger:
    """Genesis pool, agent balances, reservation DAG, epoch, partitions.

    Single-writer by construction; distributed deployments serialize
    operations through their ordering layer and rely on the
    idempotency/epoch/partition rules to survive retries and cuts.
    """

    def __init__(self, total_quanta: int, root_agent: str) -> None:
        self._genesis_total = total_quanta
        self._epoch = 0
        self._available: Dict[str, int] = {root_agent: total_quanta}
        self._partitions: Dict[str, int] = {root_agent: 0}
        self._reservations: Dict[int, Reservation] = {}
        self._next_id = 1
        self._spent = 0
        self._idempotency: Dict[Tuple[str, str], int] = {}
        self._settled_effects: Set[Tuple[str, str]] = set()
        self._uncertain_effects: Set[Tuple[str, str]] = set()
        self._lineage_spent: Dict[str, int] = {}

    # -- queries ---------------------------------------------------------
    @property
    def epoch(self) -> int:
        return self._epoch

    @property
    def genesis_total(self) -> int:
        return self._genesis_total

    @property
    def spent(self) -> int:
        return self._spent

    def available(self, agent: str) -> Optional[int]:
        return self._available.get(agent)

    def reservation(self, rid: int) -> Optional[Reservation]:
        return self._reservations.get(rid)

    def reservations(self) -> List[Reservation]:
        return [self._reservations[k] for k in sorted(self._reservations)]

    # -- agents / partitions ---------------------------------------------
    def register_agent(self, agent: str) -> None:
        """Register with zero balance. Registration never mints."""
        if agent in self._available:
            raise DuplicateAgent(agent)
        self._available[agent] = 0
        self._partitions[agent] = 0

    def set_partition(self, agent: str, partition: int) -> None:
        if agent not in self._available:
            raise UnknownAgent(agent)
        self._partitions[agent] = partition

    def heal_partitions(self) -> None:
        """All agents back to partition 0. Quarantines stay until resolved:
        healing the network does not prove an effect's outcome."""
        for a in self._partitions:
            self._partitions[a] = 0

    def _same_partition(self, a: str, b: str) -> bool:
        return self._partitions.get(a) == self._partitions.get(b)

    # -- reservation ------------------------------------------------------
    def _check_idempotency(self, lineage, key, sender, receiver, max_charge,
                           effect, parent) -> Optional[int]:
        rid = self._idempotency.get((lineage, key))
        if rid is None:
            return None
        r = self._reservations[rid]
        if (r.sender == sender and r.receiver == receiver
                and r.max_charge == max_charge and r.effect == effect
                and r.parent == parent):
            return rid
        raise IdempotencyConflict(key)

    def _check_effect_admissible(self, lineage: str, effect: str) -> None:
        key = (lineage, effect)
        if key in self._settled_effects or key in self._uncertain_effects:
            raise EffectAlreadySettledOrUncertain(effect)
        if any(r.state.is_open and r.lineage == lineage and r.effect == effect
               for r in self._reservations.values()):
            raise EffectAlreadySettledOrUncertain(effect)

    def reserve(self, sender: str, receiver: str, max_charge: int,
                lineage: str, epoch: int, effect: str,
                idempotency_key: str) -> int:
        """Escrow ``max_charge`` from sender before dispatch. Idempotent
        under (lineage, idempotency_key) with identical parameters."""
        effect = normalize_effect(effect)
        existing = self._check_idempotency(
            lineage, idempotency_key, sender, receiver, max_charge, effect, None)
        if existing is not None:
            return existing
        if max_charge <= 0:
            raise InvalidAmount()
        if epoch != self._epoch:
            raise StaleEpoch(f"supplied {epoch}, current {self._epoch}")
        if sender not in self._available:
            raise UnknownAgent(sender)
        if receiver not in self._available:
            raise UnknownAgent(receiver)
        if sender == receiver:
            raise DelegationCycle(receiver)
        if not self._same_partition(sender, receiver):
            raise PartitionConfined()
        self._check_effect_admissible(lineage, effect)
        if self._available[sender] < max_charge:
            raise InsufficientFunds(
                f"requested {max_charge}, available {self._available[sender]}")
        self._available[sender] -= max_charge
        rid = self._next_id
        self._next_id += 1
        self._reservations[rid] = Reservation(
            id=rid, sender=sender, receiver=receiver, lineage=lineage,
            epoch=epoch, effect=effect, max_charge=max_charge,
            escrow_remaining=max_charge, idempotency_key=idempotency_key,
            parent=None, chain=[sender, receiver])
        self._idempotency[(lineage, idempotency_key)] = rid
        return rid

    def sub_reserve(self, parent_id: int, receiver: str, max_charge: int,
                    effect: str, idempotency_key: str) -> int:
        """Sub-delegate carved from the parent reservation's escrow."""
        effect = normalize_effect(effect)
        parent = self._reservations.get(parent_id)
        if parent is None:
            raise UnknownReservation(parent_id)
        existing = self._check_idempotency(
            parent.lineage, idempotency_key, parent.receiver, receiver,
            max_charge, effect, parent_id)
        if existing is not None:
            return existing
        if max_charge <= 0:
            raise InvalidAmount()
        if parent.epoch != self._epoch:
            raise StaleEpoch(f"parent epoch {parent.epoch}, current {self._epoch}")
        if parent.state is not ReservationState.DISPATCHED:
            raise InvalidTransition(f"sub_reserve from {parent.state.value}")
        if receiver not in self._available:
            raise UnknownAgent(receiver)
        if receiver in parent.chain:
            raise DelegationCycle(receiver)
        if not self._same_partition(parent.receiver, receiver):
            raise PartitionConfined()
        self._check_effect_admissible(parent.lineage, effect)
        if parent.escrow_remaining < max_charge:
            raise InsufficientFunds(
                f"requested {max_charge}, available {parent.escrow_remaining}")
        parent.escrow_remaining -= max_charge
        rid = self._next_id
        self._next_id += 1
        self._reservations[rid] = Reservation(
            id=rid, sender=parent.receiver, receiver=receiver,
            lineage=parent.lineage, epoch=parent.epoch, effect=effect,
            max_charge=max_charge, escrow_remaining=max_charge,
            idempotency_key=idempotency_key, parent=parent_id,
            chain=parent.chain + [receiver])
        self._idempotency[(parent.lineage, idempotency_key)] = rid
        return rid

    # -- lifecycle ---------------------------------------------------------
    def _get(self, rid: int) -> Reservation:
        r = self._reservations.get(rid)
        if r is None:
            raise UnknownReservation(rid)
        return r

    def dispatch(self, rid: int) -> None:
        r = self._get(rid)
        if r.state is not ReservationState.RESERVED:
            raise InvalidTransition(f"dispatch from {r.state.value}")
        r.state = ReservationState.DISPATCHED

    def _has_open_children(self, rid: int) -> bool:
        return any(r.parent == rid and r.state.is_open
                   for r in self._reservations.values())

    def _refund(self, r: Reservation, amount: int) -> None:
        if amount == 0:
            return
        if r.parent is not None:
            parent = self._reservations.get(r.parent)
            if parent is not None and parent.state.is_open:
                parent.escrow_remaining += amount
                return
        self._available[r.sender] = self._available.get(r.sender, 0) + amount

    def _settle_inner(self, rid: int, actual: int) -> None:
        r = self._get(rid)
        if actual < 0:
            raise InvalidAmount()
        if actual > r.escrow_remaining:
            raise Overcharge(f"actual {actual} > max {r.escrow_remaining}")
        if self._has_open_children(rid):
            raise OpenChildren(rid)
        remainder = r.escrow_remaining - actual
        r.state = ReservationState.SETTLED
        r.settled_charge = actual
        r.escrow_remaining = 0
        self._spent += actual
        self._lineage_spent[r.lineage] = self._lineage_spent.get(r.lineage, 0) + actual
        self._settled_effects.add((r.lineage, r.effect))
        self._uncertain_effects.discard((r.lineage, r.effect))
        self._refund(r, remainder)

    def settle(self, rid: int, actual: int) -> None:
        """Settle dispatched/quarantined at actual charge, refund remainder.
        Duplicate same-charge settle is a no-op; conflicting is an error.
        Cross-partition settle quarantines and raises PartitionConfined."""
        r = self._get(rid)
        if r.state is ReservationState.SETTLED:
            if r.settled_charge == actual:
                return
            raise AlreadySettled(f"reservation {rid} settled at {r.settled_charge}")
        if r.state is ReservationState.RELEASED:
            raise LateCompletionRejected(rid)
        if r.state is ReservationState.RESERVED:
            raise InvalidTransition("settle before dispatch")
        if not self._same_partition(r.sender, r.receiver):
            self._quarantine_inner(rid)
            raise PartitionConfined()
        self._settle_inner(rid, actual)

    def late_complete(self, rid: int, actual: int) -> None:
        """Late-completion safety path; same rules as settle()."""
        self.settle(rid, actual)

    def release(self, rid: int) -> None:
        """Release a never-dispatched reservation, refunding full escrow."""
        r = self._get(rid)
        if r.state is ReservationState.RELEASED:
            return
        if r.state is not ReservationState.RESERVED:
            raise InvalidTransition(f"release from {r.state.value}")
        if self._has_open_children(rid):
            raise OpenChildren(rid)
        amount = r.escrow_remaining
        r.state = ReservationState.RELEASED
        r.escrow_remaining = 0
        self._refund(r, amount)

    def _quarantine_inner(self, rid: int) -> None:
        r = self._reservations[rid]
        if r.state is ReservationState.DISPATCHED:
            r.state = ReservationState.QUARANTINED
            self._uncertain_effects.add((r.lineage, r.effect))

    def quarantine(self, rid: int) -> None:
        """Lock an uncertain dispatched effect's credits pending resolution."""
        r = self._get(rid)
        if r.state is ReservationState.DISPATCHED:
            self._quarantine_inner(rid)
        elif r.state is ReservationState.QUARANTINED:
            return
        else:
            raise InvalidTransition(f"quarantine from {r.state.value}")

    def resolve_quarantine(self, rid: int, actual: Optional[int]) -> None:
        """Some(actual) settles; None proves no effect and releases."""
        r = self._get(rid)
        if r.state is not ReservationState.QUARANTINED:
            raise InvalidTransition(f"resolve_quarantine from {r.state.value}")
        if actual is not None:
            if not self._same_partition(r.sender, r.receiver):
                raise PartitionConfined()
            self._settle_inner(rid, actual)
        else:
            if self._has_open_children(rid):
                raise OpenChildren(rid)
            amount = r.escrow_remaining
            r.state = ReservationState.RELEASED
            r.escrow_remaining = 0
            self._uncertain_effects.discard((r.lineage, r.effect))
            self._refund(r, amount)

    def advance_epoch(self) -> EpochReport:
        """Fence earlier epochs: undispatched released, dispatched
        quarantined. Deepest reservations first so refunds land in
        still-open parents."""
        self._epoch += 1
        report = EpochReport(new_epoch=self._epoch)
        ids = [r.id for r in self._reservations.values()
               if r.state.is_open and r.epoch < self._epoch]
        ids.sort(key=lambda i: -len(self._reservations[i].chain))
        for rid in ids:
            state = self._reservations[rid].state
            if state is ReservationState.RESERVED:
                try:
                    self.release(rid)
                    report.released.append(rid)
                except EscrowError:
                    pass
            elif state is ReservationState.DISPATCHED:
                self._quarantine_inner(rid)
                report.quarantined.append(rid)
        return report

    # -- audit -------------------------------------------------------------
    def audit(self) -> Audit:
        escrow = quarantine = quarantined = 0
        for r in self._reservations.values():
            if r.state in (ReservationState.RESERVED, ReservationState.DISPATCHED):
                escrow += r.escrow_remaining
            elif r.state is ReservationState.QUARANTINED:
                quarantine += r.escrow_remaining
                quarantined += 1
        return Audit(
            genesis_total=self._genesis_total,
            available=sum(self._available.values()),
            escrow=escrow, quarantine=quarantine, spent=self._spent,
            settled_effects=len(self._settled_effects),
            quarantined_reservations=quarantined)

    def verify_invariants(self) -> None:
        """Check all six invariants; raise InvariantViolated on failure."""
        a = self.audit()
        if a.available + a.escrow + a.quarantine + a.spent != a.genesis_total:
            raise InvariantViolated("ownership partition")
        settled_sum = sum(r.settled_charge or 0 for r in self._reservations.values()
                          if r.state is ReservationState.SETTLED)
        if settled_sum != self._spent or sum(self._lineage_spent.values()) != self._spent:
            raise InvariantViolated("ledger/effect conservation")
        for r in self._reservations.values():
            if r.settled_charge is not None and r.settled_charge > r.max_charge:
                raise InvariantViolated("settled above max charge")
            if r.state.is_terminal and r.escrow_remaining != 0:
                raise InvariantViolated("terminal reservation holds escrow")
            if r.state.is_open:
                child = sum(c.escrow_remaining + (c.settled_charge or 0)
                            for c in self._reservations.values() if c.parent == r.id)
                if r.escrow_remaining + child > r.max_charge:
                    raise InvariantViolated("non-amplification")
            key = (r.lineage, r.effect)
            if r.state is ReservationState.QUARANTINED and key not in self._uncertain_effects:
                raise InvariantViolated("quarantined effect not uncertain")
            if r.state is ReservationState.SETTLED and key in self._uncertain_effects:
                raise InvariantViolated("settled effect still uncertain")
