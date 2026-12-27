/**
 * Fault-tolerant budget conservation in distributed multi-agent delegation.
 *
 * TypeScript port of the Rust `escrow-budget` crate, implementing the
 * mechanism described in Zhu & Wang, "Fault-Tolerant Budget Conservation
 * in Distributed Multi-Agent Delegation", 2026, arXiv:2610.00349
 * (independent implementation; no public reference repo accompanied the
 * paper).
 *
 * Exclusive quantized escrow credits move through a delegation DAG via
 * pre-dispatch reservation bound to (lineage, epoch, normalized effect,
 * max charge, receiver, idempotency key). Uncertain effects are
 * quarantined. Six invariants: ownership partition, ledger/effect
 * conservation, non-amplification, at-most-once settlement,
 * late-completion safety, partition confinement.
 *
 * Zero dependencies; erasable type syntax only, so Node >= 22.6 can run
 * the tests directly (`node --test tests/`) without a build step.
 */

export type ReservationState =
  | "Reserved"
  | "Dispatched"
  | "Quarantined"
  | "Settled"
  | "Released";

export interface Reservation {
  id: number;
  sender: string;
  receiver: string;
  lineage: string;
  epoch: number;
  effect: string;
  maxCharge: number;
  escrowRemaining: number;
  idempotencyKey: string;
  parent: number | null;
  chain: string[];
  state: ReservationState;
  settledCharge: number | null;
}

export interface Audit {
  genesisTotal: number;
  available: number;
  escrow: number;
  quarantine: number;
  spent: number;
  settledEffects: number;
  quarantinedReservations: number;
}

export interface EpochReport {
  newEpoch: number;
  released: number[];
  quarantined: number[];
}

/** Error with a stable machine-readable `code`. Error paths do not mutate
 * state, except partition-confined settlement, which quarantines. */
export class EscrowError extends Error {
  code: string;
  constructor(code: string, message: string) {
    super(message);
    this.code = code;
  }
}

function err(code: string, message: string): EscrowError {
  return new EscrowError(code, message);
}

/** Trim, lowercase, collapse whitespace, drop spaces around ':'/'='. */
export function normalizeEffect(raw: string): string {
  return raw
    .trim()
    .toLowerCase()
    .replace(/\s+/g, " ")
    .replace(/ : /g, ":")
    .replace(/ = /g, "=")
    .trim();
}

function isTerminal(s: ReservationState): boolean {
  return s === "Settled" || s === "Released";
}

export class Ledger {
  genesisTotal: number;
  epoch: number;
  spentTotal: number;
  #available: Map<string, number>;
  #partitions: Map<string, number>;
  #reservations: Map<number, Reservation>;
  #nextId: number;
  #idempotency: Map<string, number>;
  #settledEffects: Set<string>;
  #uncertainEffects: Set<string>;
  #lineageSpent: Map<string, number>;

  constructor(totalQuanta: number, rootAgent: string) {
    this.genesisTotal = totalQuanta;
    this.epoch = 0;
    this.spentTotal = 0;
    this.#available = new Map([[rootAgent, totalQuanta]]);
    this.#partitions = new Map([[rootAgent, 0]]);
    this.#reservations = new Map();
    this.#nextId = 1;
    this.#idempotency = new Map();
    this.#settledEffects = new Set();
    this.#uncertainEffects = new Set();
    this.#lineageSpent = new Map();
  }

  spent(): number {
    return this.spentTotal;
  }

  available(agent: string): number | undefined {
    return this.#available.get(agent);
  }

  reservation(id: number): Reservation | undefined {
    return this.#reservations.get(id);
  }

  registerAgent(agent: string): void {
    if (this.#available.has(agent)) {
      throw err("DuplicateAgent", `duplicate agent: ${agent}`);
    }
    this.#available.set(agent, 0);
    this.#partitions.set(agent, 0);
  }

  setPartition(agent: string, partition: number): void {
    if (!this.#available.has(agent)) {
      throw err("UnknownAgent", `unknown agent: ${agent}`);
    }
    this.#partitions.set(agent, partition);
  }

  /** Healing does not auto-resolve quarantines: it does not prove outcomes. */
  healPartitions(): void {
    for (const a of this.#partitions.keys()) this.#partitions.set(a, 0);
  }

  #samePartition(a: string, b: string): boolean {
    return this.#partitions.get(a) === this.#partitions.get(b);
  }

  #checkIdempotency(
    lineage: string,
    key: string,
    sender: string,
    receiver: string,
    maxCharge: number,
    effect: string,
    parent: number | null,
  ): number | null {
    const id = this.#idempotency.get(`${lineage}\0${key}`);
    if (id === undefined) return null;
    const r = this.#reservations.get(id) as Reservation;
    if (
      r.sender === sender &&
      r.receiver === receiver &&
      r.maxCharge === maxCharge &&
      r.effect === effect &&
      r.parent === parent
    ) {
      return id;
    }
    throw err("IdempotencyConflict", `idempotency key reused: ${key}`);
  }

  #checkEffectAdmissible(lineage: string, effect: string): void {
    const key = `${lineage}\0${effect}`;
    if (this.#settledEffects.has(key) || this.#uncertainEffects.has(key)) {
      throw err(
        "EffectAlreadySettledOrUncertain",
        `effect settled or uncertain: ${effect}`,
      );
    }
    for (const r of this.#reservations.values()) {
      if (!isTerminal(r.state) && r.lineage === lineage && r.effect === effect) {
        throw err(
          "EffectAlreadySettledOrUncertain",
          `effect already in flight: ${effect}`,
        );
      }
    }
  }

  /** Escrow `maxCharge` from sender before dispatch. Idempotent under
   * (lineage, idempotencyKey) with identical parameters. */
  reserve(
    sender: string,
    receiver: string,
    maxCharge: number,
    lineage: string,
    epoch: number,
    effectRaw: string,
    idempotencyKey: string,
  ): number {
    const effect = normalizeEffect(effectRaw);
    const existing = this.#checkIdempotency(
      lineage, idempotencyKey, sender, receiver, maxCharge, effect, null,
    );
    if (existing !== null) return existing;
    if (!Number.isInteger(maxCharge) || maxCharge <= 0) {
      throw err("InvalidAmount", "maxCharge must be a positive integer quantum count");
    }
    if (epoch !== this.epoch) {
      throw err("StaleEpoch", `supplied ${epoch}, current ${this.epoch}`);
    }
    const senderBalance = this.#available.get(sender);
    if (senderBalance === undefined) throw err("UnknownAgent", sender);
    if (!this.#available.has(receiver)) throw err("UnknownAgent", receiver);
    if (sender === receiver) throw err("DelegationCycle", receiver);
    if (!this.#samePartition(sender, receiver)) {
      throw err("PartitionConfined", "cross-partition delegation");
    }
    this.#checkEffectAdmissible(lineage, effect);
    if (senderBalance < maxCharge) {
      throw err(
        "InsufficientFunds",
        `requested ${maxCharge}, available ${senderBalance}`,
      );
    }
    this.#available.set(sender, senderBalance - maxCharge);
    const id = this.#nextId++;
    this.#reservations.set(id, {
      id, sender, receiver, lineage, epoch, effect,
      maxCharge, escrowRemaining: maxCharge, idempotencyKey,
      parent: null, chain: [sender, receiver],
      state: "Reserved", settledCharge: null,
    });
    this.#idempotency.set(`${lineage}\0${idempotencyKey}`, id);
    return id;
  }

  /** Sub-delegate carved from the parent reservation's escrow. */
  subReserve(
    parentId: number,
    receiver: string,
    maxCharge: number,
    effectRaw: string,
    idempotencyKey: string,
  ): number {
    const effect = normalizeEffect(effectRaw);
    const parent = this.#reservations.get(parentId);
    if (!parent) throw err("UnknownReservation", String(parentId));
    const existing = this.#checkIdempotency(
      parent.lineage, idempotencyKey, parent.receiver, receiver,
      maxCharge, effect, parentId,
    );
    if (existing !== null) return existing;
    if (!Number.isInteger(maxCharge) || maxCharge <= 0) {
      throw err("InvalidAmount", "maxCharge must be a positive integer");
    }
    if (parent.epoch !== this.epoch) {
      throw err("StaleEpoch", `parent epoch ${parent.epoch}, current ${this.epoch}`);
    }
    if (parent.state !== "Dispatched") {
      throw err("InvalidTransition", `subReserve from ${parent.state}`);
    }
    if (!this.#available.has(receiver)) throw err("UnknownAgent", receiver);
    if (parent.chain.includes(receiver)) throw err("DelegationCycle", receiver);
    if (!this.#samePartition(parent.receiver, receiver)) {
      throw err("PartitionConfined", "cross-partition sub-delegation");
    }
    this.#checkEffectAdmissible(parent.lineage, effect);
    if (parent.escrowRemaining < maxCharge) {
      throw err(
        "InsufficientFunds",
        `requested ${maxCharge}, available ${parent.escrowRemaining}`,
      );
    }
    parent.escrowRemaining -= maxCharge;
    const id = this.#nextId++;
    this.#reservations.set(id, {
      id, sender: parent.receiver, receiver, lineage: parent.lineage,
      epoch: parent.epoch, effect, maxCharge,
      escrowRemaining: maxCharge, idempotencyKey, parent: parentId,
      chain: [...parent.chain, receiver],
      state: "Reserved", settledCharge: null,
    });
    this.#idempotency.set(`${parent.lineage}\0${idempotencyKey}`, id);
    return id;
  }

  #get(id: number): Reservation {
    const r = this.#reservations.get(id);
    if (!r) throw err("UnknownReservation", String(id));
    return r;
  }

  dispatch(id: number): void {
    const r = this.#get(id);
    if (r.state !== "Reserved") {
      throw err("InvalidTransition", `dispatch from ${r.state}`);
    }
    r.state = "Dispatched";
  }

  #hasOpenChildren(id: number): boolean {
    for (const r of this.#reservations.values()) {
      if (r.parent === id && !isTerminal(r.state)) return true;
    }
    return false;
  }

  #refund(r: Reservation, amount: number): void {
    if (amount === 0) return;
    if (r.parent !== null) {
      const parent = this.#reservations.get(r.parent);
      if (parent && !isTerminal(parent.state)) {
        parent.escrowRemaining += amount;
        return;
      }
    }
    this.#available.set(r.sender, (this.#available.get(r.sender) ?? 0) + amount);
  }

  #settleInner(id: number, actual: number): void {
    const r = this.#get(id);
    if (!Number.isInteger(actual) || actual < 0) {
      throw err("InvalidAmount", "actual must be a non-negative integer");
    }
    if (actual > r.escrowRemaining) {
      throw err("Overcharge", `actual ${actual} > max ${r.escrowRemaining}`);
    }
    if (this.#hasOpenChildren(id)) throw err("OpenChildren", String(id));
    const remainder = r.escrowRemaining - actual;
    r.state = "Settled";
    r.settledCharge = actual;
    r.escrowRemaining = 0;
    this.spentTotal += actual;
    this.#lineageSpent.set(r.lineage, (this.#lineageSpent.get(r.lineage) ?? 0) + actual);
    this.#settledEffects.add(`${r.lineage}\0${r.effect}`);
    this.#uncertainEffects.delete(`${r.lineage}\0${r.effect}`);
    this.#refund(r, remainder);
  }

  /** Settle dispatched/quarantined at actual charge, refund remainder.
   * Duplicate same-charge settle is a no-op; conflicting is an error.
   * Cross-partition settle quarantines and throws PartitionConfined. */
  settle(id: number, actual: number): void {
    const r = this.#get(id);
    if (r.state === "Settled") {
      if (r.settledCharge === actual) return;
      throw err("AlreadySettled", `reservation ${id} settled at ${r.settledCharge}`);
    }
    if (r.state === "Released") throw err("LateCompletionRejected", String(id));
    if (r.state === "Reserved") {
      throw err("InvalidTransition", "settle before dispatch");
    }
    if (!this.#samePartition(r.sender, r.receiver)) {
      this.#quarantineInner(id);
      throw err("PartitionConfined", "settle across partition cut");
    }
    this.#settleInner(id, actual);
  }

  /** Late-completion safety path; same rules as settle(). */
  lateComplete(id: number, actual: number): void {
    this.settle(id, actual);
  }

  release(id: number): void {
    const r = this.#get(id);
    if (r.state === "Released") return;
    if (r.state !== "Reserved") {
      throw err("InvalidTransition", `release from ${r.state}`);
    }
    if (this.#hasOpenChildren(id)) throw err("OpenChildren", String(id));
    const amount = r.escrowRemaining;
    r.state = "Released";
    r.escrowRemaining = 0;
    this.#refund(r, amount);
  }

  #quarantineInner(id: number): void {
    const r = this.#reservations.get(id) as Reservation;
    if (r.state === "Dispatched") {
      r.state = "Quarantined";
      this.#uncertainEffects.add(`${r.lineage}\0${r.effect}`);
    }
  }

  quarantine(id: number): void {
    const r = this.#get(id);
    if (r.state === "Dispatched") this.#quarantineInner(id);
    else if (r.state === "Quarantined") return;
    else throw err("InvalidTransition", `quarantine from ${r.state}`);
  }

  /** `actual` settles; `null` proves no effect and releases. */
  resolveQuarantine(id: number, actual: number | null): void {
    const r = this.#get(id);
    if (r.state !== "Quarantined") {
      throw err("InvalidTransition", `resolveQuarantine from ${r.state}`);
    }
    if (actual !== null) {
      if (!this.#samePartition(r.sender, r.receiver)) {
        throw err("PartitionConfined", "resolve across partition cut");
      }
      this.#settleInner(id, actual);
    } else {
      if (this.#hasOpenChildren(id)) throw err("OpenChildren", String(id));
      const amount = r.escrowRemaining;
      r.state = "Released";
      r.escrowRemaining = 0;
      this.#uncertainEffects.delete(`${r.lineage}\0${r.effect}`);
      this.#refund(r, amount);
    }
  }

  /** Fence earlier epochs: undispatched released, dispatched quarantined,
   * deepest first so refunds land in still-open parents. */
  advanceEpoch(): EpochReport {
    this.epoch += 1;
    const report: EpochReport = { newEpoch: this.epoch, released: [], quarantined: [] };
    const ids = [...this.#reservations.values()]
      .filter((r) => !isTerminal(r.state) && r.epoch < this.epoch)
      .sort((a, b) => b.chain.length - a.chain.length)
      .map((r) => r.id);
    for (const id of ids) {
      const state = (this.#reservations.get(id) as Reservation).state;
      if (state === "Reserved") {
        try {
          this.release(id);
          report.released.push(id);
        } catch {
          /* open children: leave for explicit resolution */
        }
      } else if (state === "Dispatched") {
        this.#quarantineInner(id);
        report.quarantined.push(id);
      }
    }
    return report;
  }

  audit(): Audit {
    let escrow = 0;
    let quarantine = 0;
    let quarantined = 0;
    for (const r of this.#reservations.values()) {
      if (r.state === "Reserved" || r.state === "Dispatched") {
        escrow += r.escrowRemaining;
      } else if (r.state === "Quarantined") {
        quarantine += r.escrowRemaining;
        quarantined += 1;
      }
    }
    let available = 0;
    for (const v of this.#available.values()) available += v;
    return {
      genesisTotal: this.genesisTotal,
      available,
      escrow,
      quarantine,
      spent: this.spentTotal,
      settledEffects: this.#settledEffects.size,
      quarantinedReservations: quarantined,
    };
  }

  /** Check all six invariants; throw InvariantViolated on failure. */
  verifyInvariants(): void {
    const a = this.audit();
    if (a.available + a.escrow + a.quarantine + a.spent !== a.genesisTotal) {
      throw err("InvariantViolated", "ownership partition");
    }
    let settledSum = 0;
    for (const r of this.#reservations.values()) {
      if (r.state === "Settled") settledSum += r.settledCharge ?? 0;
    }
    let lineageSum = 0;
    for (const v of this.#lineageSpent.values()) lineageSum += v;
    if (settledSum !== this.spentTotal || lineageSum !== this.spentTotal) {
      throw err("InvariantViolated", "ledger/effect conservation");
    }
    for (const r of this.#reservations.values()) {
      if (r.settledCharge !== null && r.settledCharge > r.maxCharge) {
        throw err("InvariantViolated", "settled above max charge");
      }
      if (isTerminal(r.state) && r.escrowRemaining !== 0) {
        throw err("InvariantViolated", "terminal reservation holds escrow");
      }
      if (!isTerminal(r.state)) {
        let child = 0;
        for (const c of this.#reservations.values()) {
          if (c.parent === r.id) {
            child += c.escrowRemaining + (c.settledCharge ?? 0);
          }
        }
        if (r.escrowRemaining + child > r.maxCharge) {
          throw err("InvariantViolated", "non-amplification");
        }
      }
      const key = `${r.lineage}\0${r.effect}`;
      if (r.state === "Quarantined" && !this.#uncertainEffects.has(key)) {
        throw err("InvariantViolated", "quarantined effect not uncertain");
      }
      if (r.state === "Settled" && this.#uncertainEffects.has(key)) {
        throw err("InvariantViolated", "settled effect still uncertain");
      }
    }
  }
}
