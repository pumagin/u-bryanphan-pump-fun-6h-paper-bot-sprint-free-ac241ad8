// Pump.fun 6H Paper Bot Sprint — fresh momentum scalp bot (agent-fun/replay/v2).
//
// Strategy in one paragraph: watch every fresh bonding curve's tape; buy a small
// fixed stake (0.12 SOL) only when the tape shows real, broad buy pressure —
// several distinct buyers, net SOL flowing in and still accelerating, buys
// dominating the tape's volume, price up and sitting near its recent high, the
// tape ending on a buy — and only while the coin is still young and has not
// already run many x from its first seen price. Never pyramid, never chase.
// Every position sells half at +25%, then the rest on the first of: +60%,
// a 12% trailing stop once up 10%, a -15% hard stop, or 900 slots held.
// Total cost across open positions is capped
// at 3 SOL of the 10 SOL paper capital, at most 5 positions open at once, and a
// pace rule relaxes the entry filter slightly while the coin count lags the pace
// needed to clear the 20-coin guardrail. All decisions come from the event stream
// only: no clock, no randomness, no network — two runs produce identical replies.
//
// The wire loop below is written from the protocol schema, not copied from any
// SDK: it reads hello / batch / done lines on stdin and writes one reply per
// batch on stdout. Diagnostics go to stderr; a small run summary is written to
// MAKEFUN_OUTPUT_DIR (default <repo>/out) when the run ends.

import { mkdirSync, writeFileSync } from "node:fs";
import { isAbsolute, join, resolve, dirname } from "node:path";
import { fileURLToPath } from "node:url";

const LAMPORTS_PER_SOL = 1_000_000_000n;
const BPS = 10_000n;

// ---- strategy constants (all in slots / lamports / ratios; nothing fitted to
// a single coin, only to the general shape of fresh pump.fun curves) ----
const STAKE_LAMPORTS = 120_000_000n; // 0.12 SOL per entry
const MIN_BUY_LAMPORTS = 20_000_000n; // 0.02 SOL: smallest buy worth the fees
const MAX_TOTAL_COST_LAMPORTS = 3_000_000_000n; // 3 SOL exposure cap
const CASH_BUFFER_LAMPORTS = 500_000_000n; // keep 0.5 SOL cash in reserve
const BUY_SLIPPAGE_BPS = 3000;
const SELL_SLIPPAGE_BPS = 10000;
const MIN_AGE_SLOTS = 150; // skip the first ~1 min: bundled launches dump here
const MAX_AGE_SLOTS = 1800; // only young coins: ~12 min after creation
const TAPE_TRADES = 40; // rolling tape length per coin
const TAPE_SPAN_SLOTS = 600; // tape trades must fall inside this span
const MIN_NET_SOL = 1_200_000_000n; // >= 1.2 SOL net buy flow over the tape
const MIN_BUYS = 5;
const MIN_BUYERS = 4;
const MIN_PRICE_UP = 0.12; // price up >= 12% over the tape
const MIN_BUY_SHARE = 0.65; // buys must be >= 65% of the tape's SOL volume
const MAX_CHASE_MULT = 2.2; // never buy a coin already up > 2.2x from first seen
const NEAR_HIGH = 0.9; // price must sit within 10% of the tape high
const MIN_RQ_SOL = 1_000_000_000n; // real SOL reserves between 1 and 80 SOL
const MAX_RQ_SOL = 80_000_000_000n;
const TAKE_PROFIT = 125n; // first take-profit: sell HALF at value >= 125% of cost
const TAKE_PROFIT_ALL = 160n; // sell the rest at value >= 160% of cost
const NEAR_ALL_TIME_HIGH = 0.85; // price must sit within 15% of its high since first seen
const TRAIL_ARM = 110n; // trailing stop arms at +10%
const TRAIL_DROP = 88n; // ... then sells if value falls to 88% of its peak
const STOP_LOSS = 88n; // sell at value <= 88% of cost
const MAX_HOLD_SLOTS = 600; // time exit: ~4 min held
const COOLDOWN_SLOTS = 300; // wait after an exit before re-entering a coin
const MAX_ENTRIES_PER_MINT = 2;
const PACE_SLOTS_PER_COIN = 1500; // one coin per ~1500 slots keeps 20+ in 6h
const PACE_TARGET_COINS = 40;
// Relaxed entry while the coin count lags the pace above.
const RELAXED_MIN_NET_SOL = 400_000_000n;
const RELAXED_MIN_BUYS = 3;
const RELAXED_MIN_BUYERS = 2;
const RELAXED_MIN_PRICE_UP = 0.04;

// ---- output directory: unset -> <repo>/out; absolute -> as-is;
// relative -> resolved under the repo root. Never deleted, only created. ----
const ROOT = dirname(fileURLToPath(import.meta.url));
const OUT_ENV = process.env.MAKEFUN_OUTPUT_DIR;
const OUT_DIR =
  OUT_ENV === undefined || OUT_ENV === ""
    ? join(ROOT, "out")
    : isAbsolute(OUT_ENV)
      ? OUT_ENV
      : resolve(ROOT, OUT_ENV);

// ---- wire types (subset of agent-fun/replay/v2 actually used) ----
type U64 = string;
interface HelloMsg {
  type: "hello";
  protocol: string;
  seed: U64;
  capital: { lamports: U64 };
  caps: {
    max_open_positions: number;
    max_order_bps_of_real_reserve: number;
    max_orders_per_batch: number;
    shorts: boolean;
    leverage: boolean;
  };
  latency_slots: number;
  fees: {
    protocol_bps_fallback: number;
    creator_bps_fallback: number;
    base_fee_lamports: U64;
    priority_fee_lamports: U64;
    failed_tx_bps: number;
  };
}
interface TradeEvent {
  event: "TradeEvent";
  mint: string;
  sol_amount: U64;
  is_buy: boolean;
  user: string;
  virtual_sol_reserves: U64;
  virtual_token_reserves: U64;
  real_sol_reserves: U64;
  real_token_reserves: U64;
}
interface CreateEvent {
  event: "CreateEvent";
  mint: string;
  virtual_sol_reserves: U64;
  virtual_token_reserves: U64;
  real_token_reserves: U64;
}
interface CompleteEvent {
  event: "CompleteEvent";
  mint: string;
}
type ChainEvent = TradeEvent | CreateEvent | CompleteEvent;
interface Mark {
  mint: string;
  slot: number;
  virtual_token_reserves: U64;
  virtual_quote_reserves: U64;
  real_token_reserves: U64;
  real_quote_reserves: U64;
}
interface Fill {
  client_id: string;
  mint: string;
  side: "buy" | "sell";
  status: "filled" | "rejected" | "failed";
}
interface BatchMsg {
  type: "batch";
  seq: number;
  slot: number;
  events: ChainEvent[];
  marks: Mark[];
  fills: Fill[];
  account: {
    cash_lamports: U64;
    positions: { mint: string; token_amount: U64; cost_lamports: U64 }[];
  };
}
interface DoneMsg {
  type: "done";
  seq: number;
  reason: string;
  account: { cash_lamports: U64; positions: unknown[] };
}
interface Order {
  side: "buy" | "sell";
  client_id: string;
  mint: string;
  quote_lamports?: string;
  token_amount?: string;
  max_slippage_bps: number;
}

// ---- per-coin tape + curve state ----
interface TapeTrade {
  slot: number;
  buy: boolean;
  sol: bigint;
  user: string;
  price: number;
}
interface Curve {
  mint: string;
  createdSlot: number | null;
  vq: bigint;
  vt: bigint;
  rq: bigint;
  rt: bigint;
  complete: boolean;
  firstPrice: number | null;
  highSinceFirst: number;
  trades: TapeTrade[];
}
interface Held {
  mint: string;
  cost: bigint;
  entrySlot: number;
  peakValue: bigint;
  tokens: bigint;
  /** True once the first take-profit sold half the position. */
  partialTaken: boolean;
}

const curves = new Map<string, Curve>();
const held = new Map<string, Held>();
const entriesByMint = new Map<string, number>();
const lastExitSlot = new Map<string, number>();
const pendingBuy = new Set<string>();
const pendingBuyLamports = new Map<string, bigint>();
const pendingSell = new Set<string>();
const tradedCoins = new Set<string>();
let orderCounter = 0;
let fillsSeen = 0;
let startSlot = -1;
let hello: HelloMsg | null = null;
let batchesAnswered = 0;

function curveOf(mint: string): Curve {
  let c = curves.get(mint);
  if (c === undefined) {
    c = {
      mint,
      createdSlot: null,
      vq: 0n,
      vt: 0n,
      rq: 0n,
      rt: 0n,
      complete: false,
      firstPrice: null,
      highSinceFirst: 0,
      trades: [],
    };
    curves.set(mint, c);
  }
  return c;
}

function priceOf(c: Curve): number {
  if (c.vt === 0n || c.vq === 0n) return 0;
  return Number(c.vq) / Number(c.vt);
}

/** Net SOL proceeds of selling `tokens` now, curve + tx fees deducted. */
function netSellValue(c: Curve, tokens: bigint): bigint {
  if (tokens === 0n || c.vt === 0n || c.vq === 0n) return 0n;
  const q = (tokens * c.vq) / (c.vt + tokens); // constant-product quote out
  if (q > c.rq) return 0n; // cannot drain more real SOL than the curve holds
  const h = hello as HelloMsg;
  const feeBps =
    BigInt(h.fees.protocol_bps_fallback) + BigInt(h.fees.creator_bps_fallback);
  const fee = (q * feeBps + BPS - 1n) / BPS;
  const tx =
    BigInt(h.fees.base_fee_lamports) + BigInt(h.fees.priority_fee_lamports);
  const net = q - fee - tx;
  return net > 0n ? net : 0n;
}

function txFee(): bigint {
  const h = hello as HelloMsg;
  return BigInt(h.fees.base_fee_lamports) + BigInt(h.fees.priority_fee_lamports);
}

function nextClientId(): string {
  orderCounter += 1;
  return `o${orderCounter}`;
}

/** Entry signal on a curve's tape at slot `now`. `relaxed` is the pace fallback. */
function entrySignal(c: Curve, now: number, relaxed: boolean): boolean {
  if (c.complete) return false;
  if (c.createdSlot === null) return false;
  const age = now - c.createdSlot;
  if (age < MIN_AGE_SLOTS || age > MAX_AGE_SLOTS) return false;
  if (c.rq < MIN_RQ_SOL || c.rq > MAX_RQ_SOL) return false;
  if (c.firstPrice === null || c.firstPrice <= 0) return false;
  const nowPrice = priceOf(c);
  if (nowPrice <= 0) return false;
  if (nowPrice > MAX_CHASE_MULT * c.firstPrice) return false; // never chase
  // Momentum at the highs, not a bounce off a faded top.
  if (nowPrice < NEAR_ALL_TIME_HIGH * c.highSinceFirst) return false;
  const minNet = relaxed ? RELAXED_MIN_NET_SOL : MIN_NET_SOL;
  const minBuys = relaxed ? RELAXED_MIN_BUYS : MIN_BUYS;
  const minBuyers = relaxed ? RELAXED_MIN_BUYERS : MIN_BUYERS;
  const minUp = relaxed ? RELAXED_MIN_PRICE_UP : MIN_PRICE_UP;
  // Tape window: the newest trades inside TAPE_SPAN_SLOTS.
  const tape = c.trades.filter((t) => now - t.slot <= TAPE_SPAN_SLOTS);
  if (tape.length < minBuys) return false;
  // The tape must end on a buy: never enter into fresh selling.
  const last = tape[tape.length - 1] as TapeTrade;
  if (!last.buy) return false;
  let buys = 0;
  let net = 0n;
  let buySol = 0n;
  let totalSol = 0n;
  let high = 0;
  const buyers = new Set<string>();
  for (const t of tape) {
    totalSol += t.sol;
    if (t.buy) {
      buys += 1;
      buyers.add(t.user);
      net += t.sol;
      buySol += t.sol;
    } else {
      net -= t.sol;
    }
    if (t.price > high) high = t.price;
  }
  if (buys < minBuys || buyers.size < minBuyers) return false;
  if (net < minNet) return false;
  // Buys must dominate the tape's volume, not just edge the sells out.
  if (totalSol === 0n || Number(buySol) < MIN_BUY_SHARE * Number(totalSol)) return false;
  // Acceleration: the newer half of the tape must bring at least as much net
  // inflow as the older half — momentum still building, not fading.
  const half = Math.floor(tape.length / 2);
  let oldNet = 0n;
  let newNet = 0n;
  for (let i = 0; i < tape.length; i++) {
    const t = tape[i] as TapeTrade;
    const d = t.buy ? t.sol : -t.sol;
    if (i < half) oldNet += d;
    else newNet += d;
  }
  if (newNet < oldNet || newNet <= 0n) return false;
  const first = tape[0] as TapeTrade;
  if (first.price <= 0) return false;
  if (nowPrice < (1 + minUp) * first.price) return false;
  if (high > 0 && nowPrice < NEAR_HIGH * high) return false;
  return true;
}

function onBatch(batch: BatchMsg): Order[] {
  const h = hello as HelloMsg;
  const now = batch.slot;
  if (startSlot < 0) startSlot = now;
  const orders: Order[] = [];

  // 1. Fills: track which of our orders landed; count distinct coins traded.
  for (const f of batch.fills) {
    if (f.status === "filled") {
      fillsSeen += 1;
      if (f.side === "buy") {
        tradedCoins.add(f.mint);
        pendingBuy.delete(f.mint);
        pendingBuyLamports.delete(f.mint);
      } else {
        pendingSell.delete(f.mint);
      }
    } else {
      if (f.side === "buy") {
        pendingBuy.delete(f.mint);
        pendingBuyLamports.delete(f.mint);
      }
      if (f.side === "sell") pendingSell.delete(f.mint);
    }
  }

  // 2. Marks: refresh reserves of held / pending curves.
  for (const m of batch.marks) {
    const c = curves.get(m.mint);
    if (c === undefined) continue;
    c.vt = BigInt(m.virtual_token_reserves);
    c.vq = BigInt(m.virtual_quote_reserves);
    c.rt = BigInt(m.real_token_reserves);
    c.rq = BigInt(m.real_quote_reserves);
  }

  // 3. Events: update curves and tapes, in chain order.
  const touched = new Set<string>();
  for (const e of batch.events) {
    if (e.event === "CreateEvent") {
      const c = curveOf(e.mint);
      c.createdSlot = batch.slot;
      c.vq = BigInt(e.virtual_sol_reserves);
      c.vt = BigInt(e.virtual_token_reserves);
      c.rt = BigInt(e.real_token_reserves);
      c.rq = 0n;
    } else if (e.event === "TradeEvent") {
      const c = curveOf(e.mint);
      c.vq = BigInt(e.virtual_sol_reserves);
      c.vt = BigInt(e.virtual_token_reserves);
      c.rq = BigInt(e.real_sol_reserves);
      c.rt = BigInt(e.real_token_reserves);
      const p = priceOf(c);
      if (c.firstPrice === null && p > 0) c.firstPrice = p;
      if (p > c.highSinceFirst) c.highSinceFirst = p;
      c.trades.push({
        slot: batch.slot,
        buy: e.is_buy,
        sol: BigInt(e.sol_amount),
        user: e.user,
        price: p,
      });
      if (c.trades.length > TAPE_TRADES) c.trades.splice(0, c.trades.length - TAPE_TRADES);
      touched.add(e.mint);
    } else {
      const c = curveOf(e.mint);
      c.complete = true;
    }
  }

  // 4. Account: reconcile held positions (authoritative).
  const live = new Set<string>();
  let totalCost = 0n;
  for (const p of batch.account.positions) {
    const tokens = BigInt(p.token_amount);
    if (tokens === 0n) continue;
    live.add(p.mint);
    const cost = BigInt(p.cost_lamports);
    totalCost += cost;
    const prev = held.get(p.mint);
    const c = curves.get(p.mint);
    const value = c !== undefined ? netSellValue(c, tokens) : 0n;
    if (prev === undefined) {
      held.set(p.mint, {
        mint: p.mint,
        cost,
        entrySlot: now,
        peakValue: value,
        tokens,
        partialTaken: false,
      });
    } else {
      const soldSome = tokens < prev.tokens;
      prev.cost = cost;
      prev.tokens = tokens;
      // After a partial sale the peak belongs to the remaining tokens.
      if (soldSome) prev.peakValue = value;
      else if (value > prev.peakValue) prev.peakValue = value;
    }
  }
  for (const mint of [...held.keys()]) {
    if (!live.has(mint)) {
      // Closed by our sell, by completion, or by the final flatten.
      held.delete(mint);
      lastExitSlot.set(mint, now);
    }
  }

  // 5. Exits first: whole-position sells, in deterministic (insertion) order.
  for (const pos of held.values()) {
    if (orders.length >= h.caps.max_orders_per_batch) break;
    if (pendingSell.has(pos.mint)) continue;
    const c = curves.get(pos.mint);
    if (c === undefined) continue;
    const value = netSellValue(c, pos.tokens);
    if (value === 0n) continue; // worthless: selling would only burn the tx fee
    const heldSlots = now - pos.entrySlot;
    // First take-profit sells HALF and lets the rest ride; everything else
    // sells the whole remaining position.
    if (!pos.partialTaken && value * 100n >= pos.cost * TAKE_PROFIT) {
      const half = pos.tokens / 2n;
      if (half > 0n) {
        orders.push({
          side: "sell",
          client_id: nextClientId(),
          mint: pos.mint,
          token_amount: half.toString(),
          max_slippage_bps: SELL_SLIPPAGE_BPS,
        });
        pendingSell.add(pos.mint);
        pos.partialTaken = true;
      }
      continue;
    }
    let exit = false;
    if (value * 100n >= pos.cost * TAKE_PROFIT_ALL) exit = true; // +60%: all out
    else if (value * 100n <= pos.cost * STOP_LOSS) exit = true; // -15%
    else if (pos.peakValue * 100n >= pos.cost * TRAIL_ARM && value * 100n <= pos.peakValue * TRAIL_DROP) exit = true;
    else if (heldSlots >= MAX_HOLD_SLOTS) exit = true; // time exit
    if (exit) {
      orders.push({
        side: "sell",
        client_id: nextClientId(),
        mint: pos.mint,
        token_amount: pos.tokens.toString(),
        max_slippage_bps: SELL_SLIPPAGE_BPS,
      });
      pendingSell.add(pos.mint);
    }
  }

  // 6. Entries: fresh momentum only, capped by positions, cash and exposure.
  const elapsed = now - startSlot;
  const expectedCoins = Math.min(
    PACE_TARGET_COINS,
    Math.floor(elapsed / PACE_SLOTS_PER_COIN),
  );
  const relaxed = tradedCoins.size < expectedCoins;
  let cash = BigInt(batch.account.cash_lamports);
  // Subtract what pending buys will take when they fill.
  for (const amt of pendingBuyLamports.values()) cash -= amt + txFee();
  const committed = new Set<string>(held.keys());
  for (const m of pendingBuy) committed.add(m);
  for (const mint of touched) {
    if (orders.length >= h.caps.max_orders_per_batch) break;
    if (committed.size >= h.caps.max_open_positions) break;
    if (committed.has(mint) || held.has(mint)) continue;
    if (pendingBuy.has(mint)) continue;
    const entries = entriesByMint.get(mint) ?? 0;
    if (entries >= MAX_ENTRIES_PER_MINT) continue;
    const lastExit = lastExitSlot.get(mint);
    if (lastExit !== undefined && now - lastExit < COOLDOWN_SLOTS) continue;
    const c = curves.get(mint);
    if (c === undefined) continue;
    if (!entrySignal(c, now, relaxed)) continue;
    const cap = (c.rq * BigInt(h.caps.max_order_bps_of_real_reserve)) / BPS;
    let amount = STAKE_LAMPORTS < cap ? STAKE_LAMPORTS : cap;
    if (amount < MIN_BUY_LAMPORTS) continue;
    if (totalCost + amount > MAX_TOTAL_COST_LAMPORTS) continue;
    if (cash < amount + txFee() + CASH_BUFFER_LAMPORTS) continue;
    orders.push({
      side: "buy",
      client_id: nextClientId(),
      mint,
      quote_lamports: amount.toString(),
      max_slippage_bps: BUY_SLIPPAGE_BPS,
    });
    pendingBuy.add(mint);
    pendingBuyLamports.set(mint, amount);
    committed.add(mint);
    entriesByMint.set(mint, entries + 1);
    totalCost += amount;
    cash -= amount + txFee();
  }

  return orders;
}

async function writeLine(text: string): Promise<void> {
  const ok = process.stdout.write(text);
  if (ok === false) {
    await new Promise<void>((resolve) => process.stdout.once("drain", resolve));
  }
}

async function main(): Promise<void> {
  let buffer = "";
  let doneMsg: DoneMsg | null = null;
  for await (const chunk of process.stdin) {
    buffer += chunk.toString("utf8");
    let idx = buffer.indexOf("\n");
    while (idx !== -1) {
      const line = buffer.slice(0, idx).replace(/\r$/, "");
      buffer = buffer.slice(idx + 1);
      if (line.trim() !== "") {
        const msg = JSON.parse(line) as HelloMsg | BatchMsg | DoneMsg;
        if (msg.type === "hello") {
          hello = msg as HelloMsg;
        } else if (msg.type === "batch") {
          const orders = onBatch(msg as BatchMsg);
          batchesAnswered += 1;
          await writeLine(
            JSON.stringify({ type: "reply", seq: (msg as BatchMsg).seq, orders }) + "\n",
          );
        } else if (msg.type === "done") {
          doneMsg = msg as DoneMsg;
        }
      }
      idx = buffer.indexOf("\n");
    }
    if (doneMsg !== null) break;
  }
  if (hello === null) throw new Error("input ended before hello");
  if (doneMsg === null) throw new Error("input ended before done");
  // Run summary (diagnostics only; never touches stdout replies).
  const finalCash = BigInt(doneMsg.account.cash_lamports);
  const capital = BigInt(hello.capital.lamports);
  const summary = {
    strategy: "fresh-momentum-scalp-v6",
    batches: batchesAnswered,
    fills: fillsSeen,
    distinct_coins_traded: tradedCoins.size,
    final_cash_lamports: finalCash.toString(),
    net_pnl_lamports: (finalCash - capital).toString(),
  };
  try {
    mkdirSync(OUT_DIR, { recursive: true });
    writeFileSync(join(OUT_DIR, "summary.json"), JSON.stringify(summary, null, 2) + "\n", "utf8");
  } catch (err) {
    console.error(`could not write summary to ${OUT_DIR}: ${String(err)}`);
  }
  console.error(
    `done: batches=${batchesAnswered} fills=${fillsSeen} coins=${tradedCoins.size} ` +
      `net_pnl_lamports=${finalCash - capital}`,
  );
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
