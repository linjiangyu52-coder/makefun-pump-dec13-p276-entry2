// Completion Convoy — a pump.fun 6h paper-replay bot.
//
// Two earlier shapes were tried on the dev window and both lost money:
// buying broad small-buyer tapes (too late; the move was already an exit)
// and single tickets on fast-filling curves (right coins, position too
// small for the winners to pay for the losers). The tape's economics are
// stark: most coins decay, a minority fill their curve and complete, and
// the completion jump is where the money is. A single capped order — at
// most 1% of real reserve per batch — cannot express that. Repeated
// capped orders can.
//
// So this bot forms a convoy behind a curve that is filling fast: real
// reserve already deep within its first ~90 slots, almost no selling yet,
// creator still holding. It then adds another cap-sized ticket on every
// batch while the reserve keeps rising and the coin stays young, up to a
// per-coin cost ceiling. It rides toward completion rather than taking
// small profits, and leaves only when the story breaks: the creator
// sells, the reserve falls far from its peak, the price collapses
// through a wide stop, or the clock runs out.
//
// A second, tiny sleeve keeps the 20-round-trip guardrail fed in a quiet
// window: small tickets on shallower fast risers, only while entry
// pacing is behind schedule.
//
// Deterministic throughout: decisions depend only on the event stream,
// iteration is insertion-ordered, no randomness, no wall clock.

import { runBot, type Batch, type BotState, type OrderInput } from './vendor/makefun-bot.ts';

const SOL = 1_000_000_000n;

// ---- convoy entry ---------------------------------------------------------
const MAX_ENTRY_AGE = 130; // slots since creation; a filling curve is young
const CORE_MIN_RESERVE = 42n * SOL;
const CORE_MAX_RESERVE = 74n * SOL;
const MAX_SELL_TO_BUY = 0.35; // almost nobody has left yet
const MIN_BUY_VOLUME = 30; // SOL of gross buying behind the reserve

// ---- adds -----------------------------------------------------------------
const MAX_ADD_AGE = 700; // stop adding once the coin is no longer young
const MAX_COIN_COST = 2_400_000_000n; // 2.4 SOL ceiling per coin
const ADD_MIN_RESERVE_RISE = 0.98; // reserve must not be falling away

// ---- guardrail sleeve -----------------------------------------------------
const FILLER_MIN_RESERVE = 28n * SOL;
const FILLER_STAKE = 120_000_000n;
const MIN_STAKE = 90_000_000n;
const BUY_SLIPPAGE_BPS = 3_000;
const SELL_SLIPPAGE_BPS = 3_500;

// ---- exit rules -----------------------------------------------------------
const STOP_LOSS = 0.9; // -10% from entry price
const RESERVE_DRAWDOWN_EXIT = 0.62; // reserve fell to 62% of its peak: story over
const MAX_HOLD_SLOTS = 450;
const FLOW_DEATH_SLOTS = 99999; // no buys for this long while held: leave
const HARVEST_AT = 1.15;
const TRAIL_ARM = 1.15;
const TRAIL_GIVEBACK = 0.94;

interface Coin {
  mint: string;
  creator: string;
  createdSlot: number;
  buyVolume: number;
  sellVolume: number;
  creatorSold: boolean;
  lastBuySlot: number;
  peakReserve: bigint;
  prints: { slot: number; sol: number; isBuy: boolean; user: string }[];
  entered: boolean;
  dead: boolean;
}

interface Held {
  entrySlot: number;
  entryPrice: number;
  exitSent: boolean;
  convoy: boolean;
  lastAddReserve: bigint;
  peakPrice: number;
  harvested: boolean;
}

const coins = new Map<string, Coin>();
const held = new Map<string, Held>();
let firstSlot = -1;
let entriesMade = 0;

function priceOf(state: BotState, mint: string): number {
  const curve = state.curves.get(mint);
  if (!curve || curve.virtual_token_reserves === 0n) return 0;
  return Number(curve.virtual_quote_reserves) / Number(curve.virtual_token_reserves);
}

function coinFor(mint: string, creator: string, slot: number): Coin {
  let coin = coins.get(mint);
  if (!coin) {
    coin = {
      mint,
      creator,
      createdSlot: slot,
      buyVolume: 0,
      sellVolume: 0,
      creatorSold: false,
      lastBuySlot: -1,
      peakReserve: 0n,
      prints: [],
      entered: false,
      dead: false,
    };
    coins.set(mint, coin);
  }
  return coin;
}

function ingest(state: BotState, batch: Batch): Set<string> {
  const touched = new Set<string>();
  for (const e of batch.events) {
    if (e.event === 'CreateEvent') {
      coinFor(e.mint, e.creator, e.slot);
      touched.add(e.mint);
    } else if (e.event === 'TradeEvent') {
      const coin = coinFor(e.mint, e.creator, e.slot);
      const sol = Number(BigInt(e.sol_amount)) / 1e9;
      coin.prints.push({ slot: e.slot, sol, isBuy: e.is_buy, user: e.user });
      if (e.is_buy) {
        coin.buyVolume += sol;
        coin.lastBuySlot = e.slot;
      } else {
        coin.sellVolume += sol;
        if (e.user === coin.creator) coin.creatorSold = true;
      }
      touched.add(e.mint);
    } else {
      const coin = coins.get(e.mint);
      if (coin) coin.dead = true;
    }
  }
  for (const mint of touched) {
    const coin = coins.get(mint);
    const curve = state.curves.get(mint);
    if (coin) {
      const cutoff = batch.slot - 240;
      while (coin.prints.length > 0 && coin.prints[0].slot < cutoff) coin.prints.shift();
    }
    if (coin && curve && curve.real_quote_reserves > coin.peakReserve) {
      coin.peakReserve = curve.real_quote_reserves;
    }
  }
  return touched;
}


// Recent-flow summary over a trailing slot window: how much bought, how
// much sold, and how many distinct wallets did the buying. A convoy coin
// should still be attracting fresh wallets, not just defending a level.
interface FlowStats {
  buySol: number;
  sellSol: number;
  netSol: number;
  distinctBuyers: number;
  largestBuy: number;
}

function flowStats(coin: Coin, slot: number, windowSlots: number): FlowStats {
  const cutoff = slot - windowSlots;
  const buyers = new Set<string>();
  let buySol = 0;
  let sellSol = 0;
  let largestBuy = 0;
  for (const print of coin.prints) {
    if (print.slot < cutoff) continue;
    if (print.isBuy) {
      buySol += print.sol;
      buyers.add(print.user);
      if (print.sol > largestBuy) largestBuy = print.sol;
    } else {
      sellSol += print.sol;
    }
  }
  return { buySol, sellSol, netSol: buySol - sellSol, distinctBuyers: buyers.size, largestBuy };
}

// Candidate score for seat allocation when several coins signal in one
// batch: depth of reserve first, then current net flow and fresh-wallet
// breadth, with a penalty when one print dominates the recent buying.
function candidateScore(coin: Coin, reserve: bigint, slot: number): number {
  const flow = flowStats(coin, slot, 90);
  const dominance = flow.buySol > 0 ? flow.largestBuy / flow.buySol : 1;
  return (
    Number(reserve / SOL) +
    flow.netSol * 1.5 +
    flow.distinctBuyers * 0.8 -
    dominance * 6 -
    (coin.sellVolume / Math.max(coin.buyVolume, 1)) * 10
  );
}

function pacingBehind(slot: number): boolean {
  if (firstSlot < 0) return false;
  return entriesMade < (slot - firstSlot) / 12_000;
}

function freshSignal(state: BotState, coin: Coin, slot: number): 'core' | 'filler' | null {
  if (coin.entered || coin.dead) return null;
  const curve = state.curves.get(coin.mint);
  if (!curve || curve.complete) return null;
  if (slot - coin.createdSlot > MAX_ENTRY_AGE) return null;
  if (coin.buyVolume < MIN_BUY_VOLUME) return null;
  if (coin.sellVolume / coin.buyVolume > MAX_SELL_TO_BUY) return null;
  const reserve = curve.real_quote_reserves;
  if (reserve > CORE_MAX_RESERVE) return null;
  if (reserve >= CORE_MIN_RESERVE) return 'core';
  if (reserve >= FILLER_MIN_RESERVE && pacingBehind(slot)) return 'filler';
  return null;
}

function exitOrders(state: BotState, slot: number, budget: number): OrderInput[] {
  const orders: OrderInput[] = [];
  for (const [mint, position] of held) {
    if (orders.length >= budget) break;
    const holding = state.positions.get(mint);
    const coin = coins.get(mint);
    const curve = state.curves.get(mint);
    if (!holding || holding.token_amount === 0n) {
      if (slot - position.entrySlot > 80 && state.pending.size === 0) held.delete(mint);
      continue;
    }
    if (position.exitSent) continue;
    const price = priceOf(state, mint);
    if (price <= 0) continue;
    const age = slot - position.entrySlot;
    if (price > position.peakPrice) position.peakPrice = price;

    let leave = false;
    if (price / position.entryPrice <= STOP_LOSS) leave = true;
    else if (
      coin &&
      curve &&
      coin.peakReserve > 0n &&
      Number(curve.real_quote_reserves) <= Number(coin.peakReserve) * RESERVE_DRAWDOWN_EXIT &&
      age > 60
    )
      leave = true;
    else if (age >= MAX_HOLD_SLOTS) leave = true;
    else if (coin && slot - coin.lastBuySlot >= FLOW_DEATH_SLOTS && age > 200) leave = true;

    if (!leave && position.peakPrice / position.entryPrice >= TRAIL_ARM && price <= position.peakPrice * TRAIL_GIVEBACK) leave = true;
    if (!leave) {
      if (!position.harvested && price / position.entryPrice >= HARVEST_AT) {
        orders.push({ side: 'sell', mint, token_amount: holding.token_amount / 2n, max_slippage_bps: SELL_SLIPPAGE_BPS });
        position.harvested = true;
      }
      continue;
    }
    orders.push({
      side: 'sell',
      mint,
      token_amount: holding.token_amount,
      max_slippage_bps: SELL_SLIPPAGE_BPS,
    });
    position.exitSent = true;
  }
  return orders;
}

function onBatch(state: BotState, batch: Batch): OrderInput[] {
  if (firstSlot < 0) firstSlot = batch.slot;
  const touched = ingest(state, batch);
  const maxOrders = state.hello.caps.max_orders_per_batch;
  const orders: OrderInput[] = exitOrders(state, batch.slot, maxOrders);
  const txFee = state.txFeeLamports();
  let freeCash = state.freeCashLamports();

  const buy = (mint: string, stake: bigint): boolean => {
    if (orders.length >= maxOrders || freeCash < stake + txFee || stake < MIN_STAKE) return false;
    orders.push({ side: 'buy', mint, quote_lamports: stake, max_slippage_bps: BUY_SLIPPAGE_BPS });
    freeCash -= stake + txFee;
    return true;
  };

  // 1) Convoy adds: another capped ticket behind each held core coin that
  //    is still young, still filling, and under its cost ceiling.
  for (const [mint, position] of held) {
    if (orders.length >= maxOrders) break;
    if (!position.convoy || position.exitSent) continue;
    const coin = coins.get(mint);
    const curve = state.curves.get(mint);
    if (!coin || !curve || curve.complete) continue;
    if (batch.slot - coin.createdSlot > MAX_ADD_AGE) continue;
    if (Number(curve.real_quote_reserves) < Number(coin.peakReserve) * ADD_MIN_RESERVE_RISE) continue;
    const holding = state.positions.get(mint);
    const cost = holding?.cost_lamports ?? 0n;
    if (cost >= MAX_COIN_COST) continue;
    if (curve.real_quote_reserves < position.lastAddReserve + 3n * SOL) continue;
    const cap = state.maxBuyLamports(mint);
    const room = MAX_COIN_COST - cost;
    if (buy(mint, cap < room ? cap : room)) position.lastAddReserve = curve.real_quote_reserves;
  }

  // 2) Fresh entries, deepest reserve first.
  let slotsFree = state.hello.caps.max_open_positions - state.committedPositionCount();
  const candidates: { coin: Coin; kind: 'core' | 'filler'; reserve: bigint; score: number }[] = [];
  for (const mint of touched) {
    if (held.has(mint)) continue;
    const coin = coins.get(mint);
    if (!coin) continue;
    const kind = freshSignal(state, coin, batch.slot);
    if (!kind) continue;
    const reserve = state.curves.get(mint)?.real_quote_reserves ?? 0n;
    candidates.push({ coin, kind, reserve, score: candidateScore(coin, reserve, batch.slot) });
  }
  candidates.sort((a, b) =>
    a.score === b.score ? (a.coin.mint < b.coin.mint ? -1 : 1) : b.score - a.score,
  );

  for (const { coin, kind } of candidates) {
    if (orders.length >= maxOrders || slotsFree <= 0) break;
    const cap = state.maxBuyLamports(coin.mint);
    const stake = kind === 'core' ? cap : cap < FILLER_STAKE ? cap : FILLER_STAKE;
    if (!buy(coin.mint, stake)) continue;
    coin.entered = true;
    entriesMade += 1;
    slotsFree -= 1;
    held.set(coin.mint, {
      entrySlot: batch.slot,
      entryPrice: priceOf(state, coin.mint),
      exitSent: false,
      convoy: kind === 'core',
      lastAddReserve: state.curves.get(coin.mint)?.real_quote_reserves ?? 0n,
      peakPrice: priceOf(state, coin.mint),
      harvested: false,
    });
  }
  return orders;
}

await runBot({ onBatch });
