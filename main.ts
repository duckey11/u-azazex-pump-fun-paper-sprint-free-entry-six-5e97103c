// Survivor pyramid, pre-graduation harvest.
// Pump.fun paper-trading bot for the agent-fun/replay/v2 harness.
//
// Wire: the harness sends hello, batch, done as NDJSON on stdin; this bot
// answers every batch with one reply carrying its orders, echoing the
// batch seq. stdout carries replies only; diagnostics go to stderr.
// Fully deterministic: every decision comes from the event stream alone
// (slot, reserves, trades). No clock, no randomness, no environment reads,
// so two runs on the same data produce byte-identical action logs.
//
// Strategy in one paragraph: buy fresh coins fast when their first trades
// show real buy pressure, size each buy small, add to winners as they print
// new highs, harvest in stages before graduation, and cut losers hard.

import * as fs from "node:fs";
import * as readline from "node:readline";

const LAMPORTS_PER_SOL = 1_000_000_000n;
const BPS = 10_000n;

// ---- strategy parameters (lamports / bps / slots) ----
const ENTRY_SIZE_LAMPORTS = 50_000_000n; // 0.05 SOL first buy
const MIN_BUY_LAMPORTS = 10_000_000n; // 0.01 SOL minimum round-trip leg
const ENTRY_WINDOW_SLOTS = 200; // enter only this soon after creation
const ENTRY_MIN_TRADES = 5;
const ENTRY_MIN_BUY_SHARE_BPS = 8_000; // >= 80% of early SOL volume buys
const ENTRY_MIN_GAIN_BPS = 300n; // price up >= 3% from creation
const ENTRY_MAX_GAIN_BPS = 1_500n; // never chase a coin already up > 15%
const ENTRY_MIN_REAL_SOL = 1_000_000_000n; // real reserves >= 1 SOL
const PYRAMID_GAIN_BPS: bigint[] = []; // no adds: adds only fattened retrace losses
const TP1_GAIN_BPS = 1_500n; // sell half at +15%
const TRAIL_ARM_GAIN_BPS = 1_000n; // trailing arms once peak >= +10%
const TRAIL_BPS = 500n; // sell the rest 5% below peak
// Once half the position is banked, the trail loosens so the remaining half can ride a longer run instead of being shaken out by a small dip.
const TRAIL_AFTER_TP1_BPS = 800n; // 8% below peak after TP1: let runners ride
const STOP_LOSS_BPS = -400n; // hard stop at -4%
const MAX_HOLD_SLOTS = 1_500; // time stop
const GRADUATION_REAL_SOL = 70_000_000_000n; // harvest before migration
const MAX_SLIPPAGE_BPS = 500;

// ---- /output action log (best effort only; never fails the run) ----
const ACTION_LOG_PATH = "/output/actions.jsonl";
let actionLogOk = false;
let actionLogBuf: string[] = [];
try {
  fs.mkdirSync("/output", { recursive: true });
  try {
    fs.chmodSync("/output", 0o755);
  } catch {
    // The grader mount may be owned by someone else; mode is best effort.
  }
  actionLogOk = true;
} catch {
  actionLogOk = false;
}

function flushActionLog(final: boolean): void {
  if (!actionLogOk || actionLogBuf.length === 0) return;
  const text = actionLogBuf.join("\n") + "\n";
  actionLogBuf = [];
  try {
    fs.appendFileSync(ACTION_LOG_PATH, text, { mode: 0o644 });
  } catch {
    actionLogOk = false;
  }
  void final;
}

function logReply(line: string): void {
  if (!actionLogOk) return;
  actionLogBuf.push(line);
  if (actionLogBuf.length >= 512) flushActionLog(false);
}

// ---- price helpers (exact bigint ratios; price = quote / token) ----
function gainBps(pn: bigint, pd: bigint, rn: bigint, rd: bigint): bigint {
  // (pn/pd) / (rn/rd) - 1, in bps. Truncates toward zero; fine for thresholds.
  if (rn === 0n || pd === 0n || rd === 0n) return 0n;
  return ((pn * rd - rn * pd) * BPS) / (rn * pd);
}

function priceGt(an: bigint, ad: bigint, bn: bigint, bd: bigint): boolean {
  return an * bd > bn * ad;
}

// ---- state ----
interface CurveState {
  mint: string;
  createdSlot: number | null;
  createQ: bigint; // virtual quote reserves at creation (price numerator)
  createT: bigint; // virtual token reserves at creation (price denominator)
  q: bigint; // latest virtual quote reserves
  t: bigint; // latest virtual token reserves
  realQ: bigint; // latest real quote (SOL) reserves
  reservesSlot: number;
  buySol: bigint;
  sellSol: bigint;
  trades: number;
  complete: boolean;
  entered: boolean; // we have bought this coin
  exited: boolean; // fully exited; never re-enter (avoids churn)
  entrySlot: number;
  peakQ: bigint; // highest price seen since entry
  peakT: bigint;
  pyramidLevel: number;
  tp1Done: boolean;
}

interface Holding {
  tokens: bigint;
  cost: bigint; // lamports spent on tokens still held (fees included)
}

interface PendingOrder {
  mint: string;
  side: "buy" | "sell";
  amount: bigint; // buy: quote lamports; sell: token amount
}

interface OrderOut {
  side: "buy" | "sell";
  client_id: string;
  mint: string;
  quote_lamports?: string;
  token_amount?: string;
  max_slippage_bps: number;
}

function newCurve(
  mint: string,
  createdSlot: number | null,
  q: bigint,
  t: bigint,
  slot: number,
): CurveState {
  return {
    mint,
    createdSlot,
    createQ: q,
    createT: t,
    q,
    t,
    realQ: 0n,
    reservesSlot: slot,
    buySol: 0n,
    sellSol: 0n,
    trades: 0,
    complete: false,
    entered: false,
    exited: false,
    entrySlot: 0,
    peakQ: q,
    peakT: t,
    pyramidLevel: 0,
    tp1Done: false,
  };
}

class Bot {
  maxOpenPositions = 5;
  maxOrderBps = 100;
  maxOrdersPerBatch = 16;
  txFee = 105_000n;
  cash = 0n;
  positions = new Map<string, Holding>();
  curves = new Map<string, CurveState>();
  pending = new Map<string, PendingOrder>();
  orderNo = 0;
  batches = 0;

  onHello(hello: any): void {
    this.maxOpenPositions = hello.caps.max_open_positions;
    this.maxOrderBps = hello.caps.max_order_bps_of_real_reserve;
    this.maxOrdersPerBatch = hello.caps.max_orders_per_batch;
    this.txFee =
      BigInt(hello.fees.base_fee_lamports) +
      BigInt(hello.fees.priority_fee_lamports);
    this.cash = BigInt(hello.capital.lamports);
    console.error(
      `hello: capital ${hello.capital.lamports} lamports, max open ${this.maxOpenPositions}, ` +
        `max order ${this.maxOrderBps} bps of real reserve, latency ${hello.latency_slots} slots`,
    );
  }

  maxBuyLamports(mint: string): bigint {
    const c = this.curves.get(mint);
    if (c === undefined || c.complete) return 0n;
    return (c.realQ * BigInt(this.maxOrderBps)) / BPS;
  }

  committedCount(): number {
    const mints = new Set<string>(this.positions.keys());
    for (const p of this.pending.values()) {
      if (p.side === "buy") mints.add(p.mint);
    }
    return mints.size;
  }

  pendingBuyMint(mint: string): boolean {
    for (const p of this.pending.values()) {
      if (p.side === "buy" && p.mint === mint) return true;
    }
    return false;
  }

  pendingSellTokens(mint: string): bigint {
    let total = 0n;
    for (const p of this.pending.values()) {
      if (p.side === "sell" && p.mint === mint) total += p.amount;
    }
    return total;
  }

  nextClientId(): string {
    this.orderNo += 1;
    return `o${this.orderNo}`;
  }

  decide(batch: any): OrderOut[] {
    const slot: number = batch.slot;
    const orders: OrderOut[] = [];

    // 1. Fold fills: pending orders resolve, drop them.
    for (const f of batch.fills ?? []) this.pending.delete(f.client_id);

    // 2. Fold the account (authoritative cash + positions).
    this.cash = BigInt(batch.account.cash_lamports);
    this.positions.clear();
    for (const p of batch.account.positions ?? []) {
      const tokens = BigInt(p.token_amount);
      if (tokens > 0n) {
        this.positions.set(p.mint, {
          tokens,
          cost: BigInt(p.cost_lamports),
        });
      }
    }

    // 3. Fold marks (latest reserves for held / pending mints).
    for (const m of batch.marks ?? []) {
      let c = this.curves.get(m.mint);
      if (c === undefined) {
        c = newCurve(
          m.mint,
          null,
          BigInt(m.virtual_quote_reserves),
          BigInt(m.virtual_token_reserves),
          m.slot,
        );
        this.curves.set(m.mint, c);
      }
      if (m.slot < c.reservesSlot) continue;
      c.q = BigInt(m.virtual_quote_reserves);
      c.t = BigInt(m.virtual_token_reserves);
      c.realQ = BigInt(m.real_quote_reserves);
      c.reservesSlot = m.slot;
    }

    // 4. Fold events in chain order.
    for (const e of batch.events ?? []) {
      if (e.event === "CreateEvent") {
        let c = this.curves.get(e.mint);
        if (c === undefined) {
          c = newCurve(
            e.mint,
            e.slot,
            BigInt(e.virtual_sol_reserves),
            BigInt(e.virtual_token_reserves),
            e.slot,
          );
          this.curves.set(e.mint, c);
        }
        c.q = BigInt(e.virtual_sol_reserves);
        c.t = BigInt(e.virtual_token_reserves);
        c.realQ = 0n;
        c.reservesSlot = e.slot;
      } else if (e.event === "TradeEvent") {
        let c = this.curves.get(e.mint);
        if (c === undefined) {
          c = newCurve(
            e.mint,
            e.slot,
            BigInt(e.virtual_sol_reserves),
            BigInt(e.virtual_token_reserves),
            e.slot,
          );
          this.curves.set(e.mint, c);
        }
        const sol = BigInt(e.sol_amount);
        if (e.is_buy) c.buySol += sol;
        else c.sellSol += sol;
        c.trades += 1;
        c.q = BigInt(e.virtual_sol_reserves);
        c.t = BigInt(e.virtual_token_reserves);
        c.realQ = BigInt(e.real_sol_reserves);
        c.reservesSlot = e.slot;
      } else if (e.event === "CompleteEvent") {
        const c = this.curves.get(e.mint);
        if (c !== undefined) c.complete = true;
      }
    }

    // Cash free for new buys: cash minus pending buys and their tx fees.
    let spendable = this.cash;
    for (const p of this.pending.values()) {
      spendable -= this.txFee;
      if (p.side === "buy") spendable -= p.amount;
    }

    const pushBuy = (mint: string, size: bigint): void => {
      if (orders.length >= this.maxOrdersPerBatch) return;
      if (size + this.txFee > spendable) return;
      const id = this.nextClientId();
      orders.push({
        side: "buy",
        client_id: id,
        mint,
        quote_lamports: size.toString(),
        max_slippage_bps: MAX_SLIPPAGE_BPS,
      });
      this.pending.set(id, { mint, side: "buy", amount: size });
      spendable -= size + this.txFee;
    };

    const pushSell = (mint: string, tokens: bigint): void => {
      if (tokens <= 0n) return;
      if (orders.length >= this.maxOrdersPerBatch) return;
      const id = this.nextClientId();
      orders.push({
        side: "sell",
        client_id: id,
        mint,
        token_amount: tokens.toString(),
        max_slippage_bps: MAX_SLIPPAGE_BPS,
      });
      this.pending.set(id, { mint, side: "sell", amount: tokens });
    };

    // 5. Exits first, then pyramids, for every held position.
    for (const [mint, pos] of this.positions) {
      const c = this.curves.get(mint);
      if (c === undefined || c.t === 0n || c.q === 0n) continue;
      if (pos.tokens <= 0n || pos.cost <= 0n) continue;

      const held = pos.tokens - this.pendingSellTokens(mint);
      if (held <= 0n) continue; // a sell for everything is already pending

      // Track the peak price since entry (cost basis = entry average).
      if (priceGt(c.q, c.t, c.peakQ, c.peakT)) {
        c.peakQ = c.q;
        c.peakT = c.t;
      }
      const gain = gainBps(c.q, c.t, pos.cost, pos.tokens);
      const peakGain = gainBps(c.peakQ, c.peakT, pos.cost, pos.tokens);

      // Pre-graduation harvest: real reserves near migration, take it all.
      if (c.realQ >= GRADUATION_REAL_SOL) {
        pushSell(mint, held);
        c.exited = true;
        continue;
      }
      // Time stop.
      if (slot - c.entrySlot >= MAX_HOLD_SLOTS) {
        pushSell(mint, held);
        c.exited = true;
        continue;
      }
      // Hard stop-loss.
      if (gain <= STOP_LOSS_BPS) {
        pushSell(mint, held);
        c.exited = true;
        continue;
      }
      // Trailing stop off the peak.
      if (c.tp1Done) {
        if (peakGain >= TP1_GAIN_BPS && gain <= peakGain - TRAIL_AFTER_TP1_BPS) {
          pushSell(mint, held);
          c.exited = true;
          continue;
        }
      } else if (
        peakGain >= TRAIL_ARM_GAIN_BPS &&
        gain <= peakGain - TRAIL_BPS
      ) {
        pushSell(mint, held);
        c.exited = true;
        continue;
      }
      // First harvest: sell half at +30%.
      if (!c.tp1Done && gain >= TP1_GAIN_BPS) {
        const half = held / 2n;
        if (half > 0n) {
          pushSell(mint, half);
          c.tp1Done = true;
        }
        continue;
      }
      // Pyramid: add the same size on a fresh high past a gain rung.
      if (
        c.pyramidLevel < PYRAMID_GAIN_BPS.length &&
        gain >= PYRAMID_GAIN_BPS[c.pyramidLevel] &&
        !this.pendingBuyMint(mint)
      ) {
        const size =
          ENTRY_SIZE_LAMPORTS < this.maxBuyLamports(mint)
            ? ENTRY_SIZE_LAMPORTS
            : this.maxBuyLamports(mint);
        if (size >= MIN_BUY_LAMPORTS) {
          pushBuy(mint, size);
          c.pyramidLevel += 1;
        }
      }
    }

    // 6. Entries: fresh coins with strong early buy pressure, fast.
    if (this.committedCount() < this.maxOpenPositions) {
      for (const c of this.curves.values()) {
        if (orders.length >= this.maxOrdersPerBatch) break;
        if (c.entered || c.exited || c.complete) continue;
        if (c.createdSlot === null) continue;
        if (slot - c.createdSlot > ENTRY_WINDOW_SLOTS) continue;
        if (c.trades < ENTRY_MIN_TRADES) continue;
        if (c.realQ < ENTRY_MIN_REAL_SOL) continue;
        if (this.pendingBuyMint(c.mint)) continue;
        if (this.committedCount() >= this.maxOpenPositions) break;
        const volume = c.buySol + c.sellSol;
        if (volume === 0n) continue;
        const buyShareBps = (c.buySol * BPS) / volume;
        if (buyShareBps < ENTRY_MIN_BUY_SHARE_BPS) continue;
        if (c.createT === 0n || c.t === 0n) continue;
        const gain = gainBps(c.q, c.t, c.createQ, c.createT);
        if (gain < ENTRY_MIN_GAIN_BPS || gain > ENTRY_MAX_GAIN_BPS) continue;
        const size =
          ENTRY_SIZE_LAMPORTS < this.maxBuyLamports(c.mint)
            ? ENTRY_SIZE_LAMPORTS
            : this.maxBuyLamports(c.mint);
        if (size < MIN_BUY_LAMPORTS) continue;
        pushBuy(c.mint, size);
        c.entered = true;
        c.entrySlot = slot;
        c.peakQ = c.q;
        c.peakT = c.t;
        c.pyramidLevel = 0;
        c.tp1Done = false;
      }
    }

    return orders;
  }
}

async function writeLine(text: string): Promise<void> {
  const ok = process.stdout.write(text);
  if (ok === false) {
    await new Promise<void>((resolve) => {
      process.stdout.once("drain", resolve);
    });
  }
}

async function main(): Promise<void> {
  const bot = new Bot();
  const rl = readline.createInterface({
    input: process.stdin,
    crlfDelay: Infinity,
  });
  let sawHello = false;
  let sawDone = false;

  for await (const line of rl) {
    if (line.trim() === "") continue;
    let msg: any;
    try {
      msg = JSON.parse(line);
    } catch {
      console.error("ignoring non-JSON input line");
      continue;
    }
    if (msg.type === "hello") {
      if (sawHello) throw new Error("second hello");
      sawHello = true;
      bot.onHello(msg);
    } else if (msg.type === "batch") {
      if (!sawHello) throw new Error("batch before hello");
      const orders = bot.decide(msg);
      const reply = JSON.stringify({ type: "reply", seq: msg.seq, orders });
      logReply(reply);
      await writeLine(reply + "\n");
      bot.batches += 1;
    } else if (msg.type === "done") {
      if (!sawHello) throw new Error("done before hello");
      sawDone = true;
      flushActionLog(true);
      console.error(
        `done: ${msg.reason}, answered ${bot.batches} batches, ` +
          `final cash ${msg.account.cash_lamports} lamports, ` +
          `${msg.account.positions.length} positions left`,
      );
      break;
    } else {
      console.error(`ignoring unknown message type: ${String(msg.type)}`);
    }
  }

  if (!sawHello) throw new Error("input ended before hello");
  if (!sawDone) throw new Error("input ended before done");
}

main().catch((err) => {
  console.error(err instanceof Error ? err.message : String(err));
  try {
    flushActionLog(true);
  } catch {
    // never fail on logging
  }
  process.exit(1);
});
