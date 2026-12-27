//! # escrow-budget
//!
//! Fault-tolerant budget conservation in distributed multi-agent delegation,
//! implemented from the mechanism described in:
//!
//! > Zhu & Wang, "Fault-Tolerant Budget Conservation in Distributed
//! > Multi-Agent Delegation", 2026, arXiv:2610.00349.
//!
//! No public reference implementation accompanied the paper at the time of
//! writing (verified by search); this crate is an independent implementation
//! of the described mechanism, not a port of authors' code.
//!
//! ## The mechanism
//!
//! A fixed pool of **quantized credits** (integer quanta — no floats, no
//! rounding drift) is minted once, at genesis, to a root agent. After
//! genesis, credits are never created or destroyed; they only move between
//! four buckets:
//!
//! * `available[agent]` — credits an agent may still delegate;
//! * `escrow[reservation]` — credits exclusively held for one delegation;
//! * `quarantine[reservation]` — credits held for an effect whose outcome
//!   is *uncertain* (dispatched, but completion unknown);
//! * `spent` — credits consumed by settled effects.
//!
//! Delegation is **pre-dispatch reservation**: before any work is dispatched
//! to a receiver, the sender escrows the *maximum charge* of the effect.
//! The reservation is bound to a tuple
//! `(lineage, epoch, normalized effect, max charge, receiver, idempotency key)`
//! so that retries, replays, stale-epoch completions, and cross-partition
//! attempts are recognized as the same (or an inadmissible) delegation
//! rather than as new spending authority.
//!
//! A receiver may **sub-delegate**: child reservations are funded out of the
//! parent reservation's escrow, forming a delegation DAG (cycles are
//! rejected). Children must close before the parent settles, so refunds flow
//! bottom-up and a subtree can never spend more than its root grant.
//!
//! ## State machine
//!
//! ```text
//!            reserve            dispatch
//!   (none) ----------> Reserved ---------> Dispatched
//!                        |                    |   |
//!                        | release            |   | settle(actual <= max)
//!                        v                    v   v
//!                     Released           Quarantined -> Settled
//!                                          (uncertain)   ^
//!                        epoch fence / partition / timeout |
//!                     Dispatched --------------------------+
//! ```
//!
//! * `Reserved -> Released`: never dispatched, so no effect can have
//!   happened; the full escrow refunds safely.
//! * `Dispatched -> Quarantined`: outcome uncertain (timeout, partition,
//!   epoch fence). Funds stay locked — neither spent nor refunded — until
//!   the uncertainty resolves. Re-dispatching the same normalized effect in
//!   the same lineage is blocked while quarantined, so an uncertain effect
//!   is never executed twice "just in case".
//! * `Quarantined -> Settled | Released`: resolution with evidence of the
//!   actual charge, or proof the effect never happened.
//! * Late completions (after release or settlement) never move money:
//!   identical replays are idempotent no-ops, conflicting ones are errors.
//!
//! ## The six invariants
//!
//! [`Ledger::verify_invariants`] checks all six; the test suite additionally
//! drives the ledger with randomized fault injection (duplicate settles,
//! late completions, epoch fences, partitions, replays, overcharges) and
//! re-checks them after every operation.
//!
//! 1. **Ownership partition** — every quantum sits in exactly one bucket:
//!    `sum(available) + sum(escrow) + sum(quarantine) + spent == genesis`.
//! 2. **Ledger/effect conservation** — `spent` equals the sum of actual
//!    charges of settled effects, each `<=` its reservation's max charge.
//! 3. **Non-amplification** — no operation creates credits; a delegation
//!    subtree's total settled charge never exceeds its root grant, and
//!    child escrows are carved from, never added to, the parent escrow.
//! 4. **At-most-once settlement** — a reservation settles at most once;
//!    duplicate settle with the same charge is an idempotent no-op, with a
//!    different charge it is an error and moves nothing.
//! 5. **Late-completion safety** — a completion arriving after release,
//!    settlement, or an epoch fence cannot spend refunded or already-spent
//!    credits; if the funds were quarantined it settles from quarantine,
//!    capped at the reserved maximum.
//! 6. **Partition confinement** — agents in different network partitions
//!    cannot create or settle delegations across the cut; in-flight
//!    cross-partition effects are quarantined, confining their credits
//!    until the partition heals or the outcome is proven.
//!
//! ## Example
//!
//! ```
//! use escrow_budget::Ledger;
//!
//! let mut ledger = Ledger::new(1_000, "root");
//! ledger.register_agent("worker").unwrap();
//!
//! // Reserve BEFORE dispatch: 300 quanta escrowed for one effect.
//! let r = ledger.reserve("root", "worker", 300, "job-1", 0,
//!                        "summarize: report.pdf", "idem-1").unwrap();
//! ledger.dispatch(r).unwrap();
//! // Actual charge 212; the remaining 88 refund to root.
//! ledger.settle(r, 212).unwrap();
//! assert_eq!(ledger.available("root"), Some(788));
//! assert_eq!(ledger.spent(), 212);
//! ledger.verify_invariants().unwrap();
//! ```

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

/// Identifier of an agent. Agents are registered explicitly; registration
/// never mints credits (non-amplification).
pub type AgentId = String;
/// Monotonic reservation identifier assigned by the ledger.
pub type ReservationId = u64;
/// Network partition identifier. Agents sharing a partition can delegate
/// and settle with each other; agents across partitions cannot.
pub type PartitionId = u64;

/// Lifecycle state of a reservation. See the crate-level state machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReservationState {
    /// Escrowed, not yet dispatched. Safe to release.
    Reserved,
    /// Work dispatched; outcome not yet known to be final.
    Dispatched,
    /// Outcome uncertain; credits locked pending resolution.
    Quarantined,
    /// Final: actual charge consumed, remainder refunded. Terminal.
    Settled,
    /// Final: no effect charged, escrow refunded. Terminal.
    Released,
}

impl ReservationState {
    /// Terminal states never move money again.
    pub fn is_terminal(self) -> bool {
        matches!(self, ReservationState::Settled | ReservationState::Released)
    }
    /// Open states still hold escrowed or quarantined credits.
    pub fn is_open(self) -> bool {
        !self.is_terminal()
    }
}

/// A pre-dispatch reservation: escrow bound to
/// `(lineage, epoch, normalized effect, max charge, receiver, idempotency key)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reservation {
    /// Ledger-assigned id.
    pub id: ReservationId,
    /// Agent that funded the escrow (root grantor for sub-delegations is
    /// the parent reservation's receiver).
    pub sender: AgentId,
    /// Agent authorized to execute (and sub-delegate) the effect.
    pub receiver: AgentId,
    /// Delegation lineage this reservation belongs to.
    pub lineage: String,
    /// Epoch the reservation was created in. Epoch fences quarantine or
    /// release everything older.
    pub epoch: u64,
    /// Normalized effect descriptor (see [`normalize_effect`]).
    pub effect: String,
    /// Maximum charge authorized; settlement above this is impossible.
    pub max_charge: u64,
    /// Credits still held in escrow/quarantine for this reservation.
    /// Child reservations are carved out of this amount.
    pub escrow_remaining: u64,
    /// Caller-supplied idempotency key, unique per lineage.
    pub idempotency_key: String,
    /// Parent reservation, for sub-delegations in the DAG.
    pub parent: Option<ReservationId>,
    /// Agent chain from the root grantor down to `receiver`; used to
    /// reject delegation cycles.
    pub chain: Vec<AgentId>,
    /// Current lifecycle state.
    pub state: ReservationState,
    /// Actual charge, once settled.
    pub settled_charge: Option<u64>,
}

/// Errors. Every error path is *non-mutating* unless documented otherwise
/// (partition-confined settlement quarantines the reservation, which is
/// itself the safe state).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// Agent id not registered.
    UnknownAgent(AgentId),
    /// Agent id already registered.
    DuplicateAgent(AgentId),
    /// Reservation id not found.
    UnknownReservation(ReservationId),
    /// Zero (or otherwise inadmissible) charge/grant.
    InvalidAmount,
    /// Sender's available balance (or parent escrow) is below the request.
    InsufficientFunds {
        /// Credits requested.
        requested: u64,
        /// Credits actually available to fund the request.
        available: u64,
    },
    /// Reservation epoch does not match the ledger's current epoch.
    StaleEpoch {
        /// Epoch supplied by the caller.
        supplied: u64,
        /// Ledger's current epoch.
        current: u64,
    },
    /// Same idempotency key reused with different parameters.
    IdempotencyConflict(String),
    /// The normalized effect already settled in this lineage (replay), or
    /// is quarantined and must not be re-dispatched while uncertain.
    EffectAlreadySettledOrUncertain(String),
    /// Delegation would form a cycle in the DAG.
    DelegationCycle(AgentId),
    /// Sender and receiver are in different partitions, or settlement was
    /// attempted across a partition cut.
    PartitionConfined,
    /// Operation not allowed from the reservation's current state.
    InvalidTransition {
        /// Reservation concerned.
        id: ReservationId,
        /// Its current state.
        state: ReservationState,
        /// Operation attempted.
        op: &'static str,
    },
    /// Actual charge exceeds the escrowed maximum.
    Overcharge {
        /// Charge attempted.
        actual: u64,
        /// Maximum authorized (escrow remaining).
        max: u64,
    },
    /// Parent cannot close while child reservations are still open.
    OpenChildren(ReservationId),
    /// Duplicate settlement with a *different* charge (at-most-once).
    AlreadySettled {
        /// Reservation concerned.
        id: ReservationId,
        /// Charge it originally settled at.
        settled_charge: u64,
    },
    /// Completion arrived after the reservation was released; the credits
    /// were already refunded and must not be spent twice.
    LateCompletionRejected(ReservationId),
    /// An invariant check failed; carries a human-readable diagnosis.
    InvariantViolated(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::UnknownAgent(a) => write!(f, "unknown agent: {a}"),
            Error::DuplicateAgent(a) => write!(f, "duplicate agent: {a}"),
            Error::UnknownReservation(id) => write!(f, "unknown reservation: {id}"),
            Error::InvalidAmount => write!(f, "invalid (zero) amount"),
            Error::InsufficientFunds {
                requested,
                available,
            } => {
                write!(
                    f,
                    "insufficient funds: requested {requested}, available {available}"
                )
            }
            Error::StaleEpoch { supplied, current } => {
                write!(f, "stale epoch: supplied {supplied}, current {current}")
            }
            Error::IdempotencyConflict(k) => {
                write!(f, "idempotency key reused with different parameters: {k}")
            }
            Error::EffectAlreadySettledOrUncertain(e) => {
                write!(f, "effect already settled or uncertain in lineage: {e}")
            }
            Error::DelegationCycle(a) => write!(f, "delegation cycle via agent: {a}"),
            Error::PartitionConfined => write!(f, "operation confined by network partition"),
            Error::InvalidTransition { id, state, op } => {
                write!(f, "cannot {op} reservation {id} in state {state:?}")
            }
            Error::Overcharge { actual, max } => {
                write!(f, "actual charge {actual} exceeds escrowed maximum {max}")
            }
            Error::OpenChildren(id) => write!(f, "reservation {id} has open children"),
            Error::AlreadySettled { id, settled_charge } => {
                write!(f, "reservation {id} already settled at {settled_charge}")
            }
            Error::LateCompletionRejected(id) => {
                write!(f, "late completion rejected for released reservation {id}")
            }
            Error::InvariantViolated(m) => write!(f, "invariant violated: {m}"),
        }
    }
}

impl std::error::Error for Error {}

/// Result alias for ledger operations.
pub type Result<T> = std::result::Result<T, Error>;

/// Normalize an effect descriptor so trivially-different spellings of the
/// same effect collide: trim, lowercase, collapse internal whitespace, and
/// drop spaces around `:` and `=` separators. Replay detection and
/// quarantine blocking operate on the normalized form.
pub fn normalize_effect(raw: &str) -> String {
    let lowered = raw.trim().to_lowercase();
    let mut out = String::with_capacity(lowered.len());
    let mut last_was_space = false;
    for ch in lowered.chars() {
        if ch.is_whitespace() {
            if !last_was_space && !out.is_empty() {
                out.push(' ');
            }
            last_was_space = true;
        } else {
            out.push(ch);
            last_was_space = false;
        }
    }
    out.replace(" : ", ":")
        .replace(" = ", "=")
        .trim()
        .to_string()
}

/// Outcome of an epoch fence ([`Ledger::advance_epoch`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EpochReport {
    /// The new current epoch.
    pub new_epoch: u64,
    /// Undispatched reservations released (safe refund).
    pub released: Vec<ReservationId>,
    /// Dispatched reservations quarantined (uncertain outcome).
    pub quarantined: Vec<ReservationId>,
}

/// Point-in-time bucket totals; the ownership-partition invariant is
/// `available + escrow + quarantine + spent == genesis_total`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Audit {
    /// Credits minted at genesis.
    pub genesis_total: u64,
    /// Sum of agent available balances.
    pub available: u64,
    /// Sum of escrow held by Reserved/Dispatched reservations.
    pub escrow: u64,
    /// Sum of credits locked in Quarantined reservations.
    pub quarantine: u64,
    /// Credits consumed by settled effects.
    pub spent: u64,
    /// Number of settled effects.
    pub settled_effects: usize,
    /// Number of currently quarantined reservations.
    pub quarantined_reservations: usize,
}

/// The budget ledger: genesis pool, agent balances, reservation DAG,
/// epoch, and partition assignment. Single-writer by construction
/// (`&mut self` on every mutation); distributed deployments serialize
/// operations through their consensus/ordering layer and use the
/// idempotency/epoch/partition rules here to survive retries and cuts.
#[derive(Debug, Clone)]
pub struct Ledger {
    genesis_total: u64,
    epoch: u64,
    available: BTreeMap<AgentId, u64>,
    partitions: BTreeMap<AgentId, PartitionId>,
    reservations: BTreeMap<ReservationId, Reservation>,
    next_id: ReservationId,
    spent: u64,
    /// (lineage, idempotency_key) -> reservation id.
    idempotency_index: BTreeMap<(String, String), ReservationId>,
    /// (lineage, normalized effect) that have settled.
    settled_effects: BTreeSet<(String, String)>,
    /// (lineage, normalized effect) currently quarantined/uncertain.
    uncertain_effects: BTreeSet<(String, String)>,
    /// Sum of settled charges per lineage (conservation cross-check).
    lineage_spent: BTreeMap<String, u64>,
}

impl Ledger {
    /// Create a ledger minting `total_quanta` to `root_agent` at genesis.
    /// This is the only mint that ever happens.
    pub fn new(total_quanta: u64, root_agent: &str) -> Self {
        let mut available = BTreeMap::new();
        available.insert(root_agent.to_string(), total_quanta);
        let mut partitions = BTreeMap::new();
        partitions.insert(root_agent.to_string(), 0);
        Ledger {
            genesis_total: total_quanta,
            epoch: 0,
            available,
            partitions,
            reservations: BTreeMap::new(),
            next_id: 1,
            spent: 0,
            idempotency_index: BTreeMap::new(),
            settled_effects: BTreeSet::new(),
            uncertain_effects: BTreeSet::new(),
            lineage_spent: BTreeMap::new(),
        }
    }

    /// Current epoch. Reservations must be created in the current epoch.
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Credits minted at genesis.
    pub fn genesis_total(&self) -> u64 {
        self.genesis_total
    }

    /// Total credits consumed by settled effects.
    pub fn spent(&self) -> u64 {
        self.spent
    }

    /// Register an agent with a zero balance. Registration never mints.
    pub fn register_agent(&mut self, agent: &str) -> Result<()> {
        if self.available.contains_key(agent) {
            return Err(Error::DuplicateAgent(agent.to_string()));
        }
        self.available.insert(agent.to_string(), 0);
        self.partitions.insert(agent.to_string(), 0);
        Ok(())
    }

    /// Available (unescrowed) balance of an agent, if registered.
    pub fn available(&self, agent: &str) -> Option<u64> {
        self.available.get(agent).copied()
    }

    /// Look up a reservation.
    pub fn reservation(&self, id: ReservationId) -> Option<&Reservation> {
        self.reservations.get(&id)
    }

    /// All reservations, in id order.
    pub fn reservations(&self) -> impl Iterator<Item = &Reservation> {
        self.reservations.values()
    }

    /// Assign an agent to a network partition. Moving an agent across a
    /// cut does not move its credits; cross-partition delegation and
    /// settlement are confined from that moment on.
    pub fn set_partition(&mut self, agent: &str, partition: PartitionId) -> Result<()> {
        if !self.available.contains_key(agent) {
            return Err(Error::UnknownAgent(agent.to_string()));
        }
        self.partitions.insert(agent.to_string(), partition);
        Ok(())
    }

    /// Heal a partition: place every agent back in partition 0.
    /// Quarantined reservations stay quarantined until explicitly
    /// resolved — healing the network does not prove an effect's outcome.
    pub fn heal_partitions(&mut self) {
        for p in self.partitions.values_mut() {
            *p = 0;
        }
    }

    fn same_partition(&self, a: &str, b: &str) -> bool {
        self.partitions.get(a) == self.partitions.get(b)
    }

    /// Reserve `max_charge` quanta from `sender`'s available balance into
    /// exclusive escrow for `receiver`, **before dispatch**. Bound to
    /// `(lineage, epoch, normalized effect, max_charge, receiver,
    /// idempotency_key)`.
    ///
    /// Idempotent: repeating the call with the same lineage + idempotency
    /// key and identical parameters returns the original reservation id
    /// without escrowing twice. The same key with different parameters is
    /// an [`Error::IdempotencyConflict`].
    #[allow(clippy::too_many_arguments)]
    pub fn reserve(
        &mut self,
        sender: &str,
        receiver: &str,
        max_charge: u64,
        lineage: &str,
        epoch: u64,
        effect: &str,
        idempotency_key: &str,
    ) -> Result<ReservationId> {
        let effect = normalize_effect(effect);
        if let Some(existing) = self.check_idempotency(
            lineage,
            idempotency_key,
            sender,
            receiver,
            max_charge,
            &effect,
            None,
        )? {
            return Ok(existing);
        }
        if max_charge == 0 {
            return Err(Error::InvalidAmount);
        }
        if epoch != self.epoch {
            return Err(Error::StaleEpoch {
                supplied: epoch,
                current: self.epoch,
            });
        }
        let sender_balance = *self
            .available
            .get(sender)
            .ok_or_else(|| Error::UnknownAgent(sender.to_string()))?;
        if !self.available.contains_key(receiver) {
            return Err(Error::UnknownAgent(receiver.to_string()));
        }
        if sender == receiver {
            return Err(Error::DelegationCycle(receiver.to_string()));
        }
        if !self.same_partition(sender, receiver) {
            return Err(Error::PartitionConfined);
        }
        self.check_effect_admissible(lineage, &effect)?;
        if sender_balance < max_charge {
            return Err(Error::InsufficientFunds {
                requested: max_charge,
                available: sender_balance,
            });
        }
        *self.available.get_mut(sender).expect("checked above") -= max_charge;
        let id = self.next_id;
        self.next_id += 1;
        let reservation = Reservation {
            id,
            sender: sender.to_string(),
            receiver: receiver.to_string(),
            lineage: lineage.to_string(),
            epoch,
            effect,
            max_charge,
            escrow_remaining: max_charge,
            idempotency_key: idempotency_key.to_string(),
            parent: None,
            chain: vec![sender.to_string(), receiver.to_string()],
            state: ReservationState::Reserved,
            settled_charge: None,
        };
        self.idempotency_index
            .insert((lineage.to_string(), idempotency_key.to_string()), id);
        self.reservations.insert(id, reservation);
        Ok(id)
    }

    /// Sub-delegate from a parent reservation's escrow. The child's
    /// `max_charge` is carved out of the parent's `escrow_remaining`
    /// (non-amplification: children cannot collectively exceed the grant),
    /// inherits the parent's lineage and epoch, and extends the agent
    /// chain — delegating back to an ancestor is a cycle and is rejected.
    pub fn sub_reserve(
        &mut self,
        parent_id: ReservationId,
        receiver: &str,
        max_charge: u64,
        effect: &str,
        idempotency_key: &str,
    ) -> Result<ReservationId> {
        let effect = normalize_effect(effect);
        let parent = self
            .reservations
            .get(&parent_id)
            .cloned()
            .ok_or(Error::UnknownReservation(parent_id))?;
        if let Some(existing) = self.check_idempotency(
            &parent.lineage,
            idempotency_key,
            &parent.receiver,
            receiver,
            max_charge,
            &effect,
            Some(parent_id),
        )? {
            return Ok(existing);
        }
        if max_charge == 0 {
            return Err(Error::InvalidAmount);
        }
        if parent.epoch != self.epoch {
            return Err(Error::StaleEpoch {
                supplied: parent.epoch,
                current: self.epoch,
            });
        }
        if parent.state != ReservationState::Dispatched {
            return Err(Error::InvalidTransition {
                id: parent_id,
                state: parent.state,
                op: "sub_reserve",
            });
        }
        if !self.available.contains_key(receiver) {
            return Err(Error::UnknownAgent(receiver.to_string()));
        }
        if parent.chain.iter().any(|a| a == receiver) {
            return Err(Error::DelegationCycle(receiver.to_string()));
        }
        if !self.same_partition(&parent.receiver, receiver) {
            return Err(Error::PartitionConfined);
        }
        self.check_effect_admissible(&parent.lineage, &effect)?;
        if parent.escrow_remaining < max_charge {
            return Err(Error::InsufficientFunds {
                requested: max_charge,
                available: parent.escrow_remaining,
            });
        }
        let id = self.next_id;
        self.next_id += 1;
        let mut chain = parent.chain.clone();
        chain.push(receiver.to_string());
        let reservation = Reservation {
            id,
            sender: parent.receiver.clone(),
            receiver: receiver.to_string(),
            lineage: parent.lineage.clone(),
            epoch: parent.epoch,
            effect,
            max_charge,
            escrow_remaining: max_charge,
            idempotency_key: idempotency_key.to_string(),
            parent: Some(parent_id),
            chain,
            state: ReservationState::Reserved,
            settled_charge: None,
        };
        self.reservations
            .get_mut(&parent_id)
            .expect("parent checked above")
            .escrow_remaining -= max_charge;
        self.idempotency_index
            .insert((parent.lineage.clone(), idempotency_key.to_string()), id);
        self.reservations.insert(id, reservation);
        Ok(id)
    }

    #[allow(clippy::too_many_arguments)]
    fn check_idempotency(
        &self,
        lineage: &str,
        key: &str,
        sender: &str,
        receiver: &str,
        max_charge: u64,
        effect: &str,
        parent: Option<ReservationId>,
    ) -> Result<Option<ReservationId>> {
        if let Some(id) = self
            .idempotency_index
            .get(&(lineage.to_string(), key.to_string()))
        {
            let r = &self.reservations[id];
            if r.sender == sender
                && r.receiver == receiver
                && r.max_charge == max_charge
                && r.effect == effect
                && r.parent == parent
            {
                return Ok(Some(*id));
            }
            return Err(Error::IdempotencyConflict(key.to_string()));
        }
        Ok(None)
    }

    fn check_effect_admissible(&self, lineage: &str, effect: &str) -> Result<()> {
        let key = (lineage.to_string(), effect.to_string());
        if self.settled_effects.contains(&key) || self.uncertain_effects.contains(&key) {
            return Err(Error::EffectAlreadySettledOrUncertain(effect.to_string()));
        }
        // An identical effect already in flight in this lineage must not be
        // dispatched a second time under a fresh idempotency key.
        if self
            .reservations
            .values()
            .any(|r| r.state.is_open() && r.lineage == lineage && r.effect == effect)
        {
            return Err(Error::EffectAlreadySettledOrUncertain(effect.to_string()));
        }
        Ok(())
    }

    /// Mark a reservation dispatched. Only `Reserved -> Dispatched`.
    /// After dispatch the escrow can no longer be simply released: the
    /// effect may have happened, so uncertainty must go through quarantine.
    pub fn dispatch(&mut self, id: ReservationId) -> Result<()> {
        let r = self
            .reservations
            .get_mut(&id)
            .ok_or(Error::UnknownReservation(id))?;
        if r.state != ReservationState::Reserved {
            return Err(Error::InvalidTransition {
                id,
                state: r.state,
                op: "dispatch",
            });
        }
        r.state = ReservationState::Dispatched;
        Ok(())
    }

    fn has_open_children(&self, id: ReservationId) -> bool {
        self.reservations
            .values()
            .any(|r| r.parent == Some(id) && r.state.is_open())
    }

    /// Refund `amount` to wherever the reservation's escrow came from:
    /// the parent reservation's escrow if it is still open, otherwise the
    /// sender's available balance.
    fn refund(&mut self, reservation: &Reservation, amount: u64) {
        if amount == 0 {
            return;
        }
        if let Some(parent_id) = reservation.parent {
            if let Some(parent) = self.reservations.get_mut(&parent_id) {
                if parent.state.is_open() {
                    parent.escrow_remaining += amount;
                    return;
                }
            }
        }
        *self
            .available
            .entry(reservation.sender.clone())
            .or_insert(0) += amount;
    }

    fn settle_inner(&mut self, id: ReservationId, actual: u64) -> Result<()> {
        let r = self
            .reservations
            .get(&id)
            .cloned()
            .ok_or(Error::UnknownReservation(id))?;
        if actual > r.escrow_remaining {
            return Err(Error::Overcharge {
                actual,
                max: r.escrow_remaining,
            });
        }
        if self.has_open_children(id) {
            return Err(Error::OpenChildren(id));
        }
        let remainder = r.escrow_remaining - actual;
        let res = self.reservations.get_mut(&id).expect("checked above");
        res.state = ReservationState::Settled;
        res.settled_charge = Some(actual);
        res.escrow_remaining = 0;
        self.spent += actual;
        *self.lineage_spent.entry(r.lineage.clone()).or_insert(0) += actual;
        self.settled_effects
            .insert((r.lineage.clone(), r.effect.clone()));
        self.uncertain_effects
            .remove(&(r.lineage.clone(), r.effect.clone()));
        self.refund(&r, remainder);
        Ok(())
    }

    /// Settle a dispatched (or quarantined) reservation at `actual`
    /// charge, refunding the remainder. At-most-once: repeating with the
    /// same charge is an idempotent no-op; a different charge errors and
    /// moves nothing. Settling across a partition cut quarantines the
    /// reservation instead and returns [`Error::PartitionConfined`].
    pub fn settle(&mut self, id: ReservationId, actual: u64) -> Result<()> {
        let r = self
            .reservations
            .get(&id)
            .cloned()
            .ok_or(Error::UnknownReservation(id))?;
        match r.state {
            ReservationState::Settled => {
                if r.settled_charge == Some(actual) {
                    Ok(())
                } else {
                    Err(Error::AlreadySettled {
                        id,
                        settled_charge: r.settled_charge.unwrap_or(0),
                    })
                }
            }
            ReservationState::Released => Err(Error::LateCompletionRejected(id)),
            ReservationState::Reserved => Err(Error::InvalidTransition {
                id,
                state: r.state,
                op: "settle",
            }),
            ReservationState::Dispatched | ReservationState::Quarantined => {
                if !self.same_partition(&r.sender, &r.receiver) {
                    self.quarantine_inner(id);
                    return Err(Error::PartitionConfined);
                }
                self.settle_inner(id, actual)
            }
        }
    }

    /// A completion report arriving possibly late (after timeout, epoch
    /// fence, or release). This is the late-completion safety path:
    /// quarantined funds settle from quarantine (capped at the maximum),
    /// settled reservations accept only identical replays, and released
    /// reservations reject the completion without moving money — refunded
    /// credits are never spent a second time.
    pub fn late_complete(&mut self, id: ReservationId, actual: u64) -> Result<()> {
        // Same rules as settle(); the distinct entry point documents intent
        // at call sites handling asynchronous completion reports.
        self.settle(id, actual)
    }

    /// Release a never-dispatched reservation, refunding its full escrow.
    /// Dispatched reservations cannot be released (outcome uncertain —
    /// quarantine them). Releasing an already-released reservation is an
    /// idempotent no-op.
    pub fn release(&mut self, id: ReservationId) -> Result<()> {
        let r = self
            .reservations
            .get(&id)
            .cloned()
            .ok_or(Error::UnknownReservation(id))?;
        match r.state {
            ReservationState::Released => Ok(()),
            ReservationState::Reserved => {
                if self.has_open_children(id) {
                    return Err(Error::OpenChildren(id));
                }
                let amount = r.escrow_remaining;
                let res = self.reservations.get_mut(&id).expect("checked above");
                res.state = ReservationState::Released;
                res.escrow_remaining = 0;
                self.refund(&r, amount);
                Ok(())
            }
            state => Err(Error::InvalidTransition {
                id,
                state,
                op: "release",
            }),
        }
    }

    fn quarantine_inner(&mut self, id: ReservationId) {
        if let Some(r) = self.reservations.get_mut(&id) {
            if r.state == ReservationState::Dispatched {
                r.state = ReservationState::Quarantined;
                let key = (r.lineage.clone(), r.effect.clone());
                self.uncertain_effects.insert(key);
            }
        }
    }

    /// Quarantine a dispatched reservation whose outcome is uncertain
    /// (timeout, crash, partition). Credits stay locked; the effect cannot
    /// be re-reserved in this lineage until resolved. Idempotent for
    /// already-quarantined reservations.
    pub fn quarantine(&mut self, id: ReservationId) -> Result<()> {
        let r = self
            .reservations
            .get(&id)
            .ok_or(Error::UnknownReservation(id))?;
        match r.state {
            ReservationState::Dispatched => {
                self.quarantine_inner(id);
                Ok(())
            }
            ReservationState::Quarantined => Ok(()),
            state => Err(Error::InvalidTransition {
                id,
                state,
                op: "quarantine",
            }),
        }
    }

    /// Resolve a quarantined reservation with evidence: `Some(actual)`
    /// settles at that charge (remainder refunded), `None` is proof the
    /// effect never happened and releases the full escrow. Either way the
    /// effect leaves the uncertain set exactly once.
    pub fn resolve_quarantine(&mut self, id: ReservationId, actual: Option<u64>) -> Result<()> {
        let r = self
            .reservations
            .get(&id)
            .cloned()
            .ok_or(Error::UnknownReservation(id))?;
        if r.state != ReservationState::Quarantined {
            return Err(Error::InvalidTransition {
                id,
                state: r.state,
                op: "resolve_quarantine",
            });
        }
        match actual {
            Some(charge) => {
                if !self.same_partition(&r.sender, &r.receiver) {
                    return Err(Error::PartitionConfined);
                }
                self.settle_inner(id, charge)
            }
            None => {
                if self.has_open_children(id) {
                    return Err(Error::OpenChildren(id));
                }
                let amount = r.escrow_remaining;
                let res = self.reservations.get_mut(&id).expect("checked above");
                res.state = ReservationState::Released;
                res.escrow_remaining = 0;
                self.uncertain_effects
                    .remove(&(r.lineage.clone(), r.effect.clone()));
                self.refund(&r, amount);
                Ok(())
            }
        }
    }

    /// Advance the epoch, fencing everything from earlier epochs:
    /// undispatched reservations are released (no effect can have
    /// happened), dispatched ones are quarantined (outcome uncertain).
    /// New reservations must carry the new epoch. This is how a
    /// coordinator revokes a whole generation of delegations without
    /// risking double-spend from stragglers.
    pub fn advance_epoch(&mut self) -> EpochReport {
        self.epoch += 1;
        let mut report = EpochReport {
            new_epoch: self.epoch,
            ..Default::default()
        };
        // Deepest first so child refunds land in still-open parents, then
        // parents release/quarantine with their full remaining escrow.
        let mut ids: Vec<ReservationId> = self
            .reservations
            .values()
            .filter(|r| r.state.is_open() && r.epoch < self.epoch)
            .map(|r| r.id)
            .collect();
        ids.sort_by_key(|id| std::cmp::Reverse(self.reservations[id].chain.len()));
        for id in ids {
            let state = self.reservations[&id].state;
            match state {
                ReservationState::Reserved => {
                    // Children of a Reserved parent cannot exist (sub-
                    // delegation requires Dispatched), but a Reserved
                    // child of a Dispatched parent releases into it.
                    if self.release(id).is_ok() {
                        report.released.push(id);
                    }
                }
                ReservationState::Dispatched => {
                    self.quarantine_inner(id);
                    report.quarantined.push(id);
                }
                _ => {}
            }
        }
        report
    }

    /// Bucket totals for auditing.
    pub fn audit(&self) -> Audit {
        let mut escrow = 0u64;
        let mut quarantine = 0u64;
        let mut quarantined = 0usize;
        for r in self.reservations.values() {
            match r.state {
                ReservationState::Reserved | ReservationState::Dispatched => {
                    escrow += r.escrow_remaining;
                }
                ReservationState::Quarantined => {
                    quarantine += r.escrow_remaining;
                    quarantined += 1;
                }
                ReservationState::Settled | ReservationState::Released => {}
            }
        }
        Audit {
            genesis_total: self.genesis_total,
            available: self.available.values().sum(),
            escrow,
            quarantine,
            spent: self.spent,
            settled_effects: self.settled_effects.len(),
            quarantined_reservations: quarantined,
        }
    }

    /// Verify all six invariants against current state: ownership
    /// partition; ledger/effect conservation; non-amplification;
    /// at-most-once settlement and late-completion safety (structural:
    /// terminal reservations hold no escrow to spend again); partition
    /// confinement bookkeeping (quarantined effects are exactly the
    /// uncertain set, and nothing settled is still uncertain).
    pub fn verify_invariants(&self) -> Result<()> {
        let audit = self.audit();
        // 1. Ownership partition.
        let bucket_sum = audit.available + audit.escrow + audit.quarantine + audit.spent;
        if bucket_sum != audit.genesis_total {
            return Err(Error::InvariantViolated(format!(
                "ownership partition: buckets sum {bucket_sum} != genesis {}",
                audit.genesis_total
            )));
        }
        // 2. Ledger/effect conservation.
        let settled_sum: u64 = self
            .reservations
            .values()
            .filter(|r| r.state == ReservationState::Settled)
            .map(|r| r.settled_charge.unwrap_or(0))
            .sum();
        if settled_sum != self.spent {
            return Err(Error::InvariantViolated(format!(
                "conservation: settled charges {settled_sum} != spent {}",
                self.spent
            )));
        }
        let lineage_sum: u64 = self.lineage_spent.values().sum();
        if lineage_sum != self.spent {
            return Err(Error::InvariantViolated(format!(
                "conservation: lineage spent {lineage_sum} != spent {}",
                self.spent
            )));
        }
        for r in self.reservations.values() {
            if let Some(charge) = r.settled_charge {
                if charge > r.max_charge {
                    return Err(Error::InvariantViolated(format!(
                        "conservation: reservation {} settled {charge} > max {}",
                        r.id, r.max_charge
                    )));
                }
            }
            // 4/5. Terminal reservations hold no escrow to spend again.
            if r.state.is_terminal() && r.escrow_remaining != 0 {
                return Err(Error::InvariantViolated(format!(
                    "at-most-once/late-completion: terminal reservation {} holds {}",
                    r.id, r.escrow_remaining
                )));
            }
            // 3. Non-amplification, per reservation: escrow remaining plus
            // open/closed child allocations never exceeds the grant.
            let child_allocated: u64 = self
                .reservations
                .values()
                .filter(|c| c.parent == Some(r.id))
                .map(|c| {
                    // Child's grant minus what it refunded back is not
                    // directly stored; the binding constraint is that
                    // escrow_remaining + sum(child escrow + child settled)
                    // <= max_charge while children are open or settled.
                    c.escrow_remaining + c.settled_charge.unwrap_or(0)
                })
                .sum();
            if r.state.is_open() && r.escrow_remaining + child_allocated > r.max_charge {
                return Err(Error::InvariantViolated(format!(
                    "non-amplification: reservation {} escrow {} + children {} > max {}",
                    r.id, r.escrow_remaining, child_allocated, r.max_charge
                )));
            }
        }
        // 6. Partition confinement bookkeeping: uncertain set exactly
        // covers quarantined effects; nothing settled is still uncertain.
        for r in self.reservations.values() {
            let key = (r.lineage.clone(), r.effect.clone());
            if r.state == ReservationState::Quarantined && !self.uncertain_effects.contains(&key) {
                return Err(Error::InvariantViolated(format!(
                    "partition confinement: quarantined reservation {} not in uncertain set",
                    r.id
                )));
            }
            if r.state == ReservationState::Settled && self.uncertain_effects.contains(&key) {
                return Err(Error::InvariantViolated(format!(
                    "partition confinement: settled reservation {} still uncertain",
                    r.id
                )));
            }
        }
        Ok(())
    }
}
