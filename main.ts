// Pump.fun Sharpe Sprint — steady momentum scalper.
//
// Goal is hourly Sharpe, not max PnL: many small, quick, diversified round
// trips with tight exits beat one moonshot. The bot watches every new
// bonding curve from its CreateEvent, buys only launches that show genuine
// distributed buy pressure (several distinct buyers, positive net SOL flow,
// a modest run-up, creator still holding), then exits fast on a small
// take-profit, a tight stop-loss, a trailing stop, a short max hold, or a
// creator sell. Stakes are small (0.06 SOL per coin) so one bad coin cannot
// hurt, and turnover is fast so the 20-coin guardrail is cleared early.
//
// Protocol: the harness sends a hello, then one batch per slot, then done;
// the bot answers each batch with one reply carrying its orders. All money
// math is bigint lamports; ratios are plain numbers. Deterministic by
// construction: no clock, no randomness, no environment reads, no network,
// iteration only over insertion-ordered maps fed by the batch stream.

import { LAMPORTS_PER_SOL, runBot, type Batch, type BotState, type OrderInput, type Pubkey } from "./vendor/makefun-bot.ts";

const LAMPORTS = 1_000_000_000n;
const FEE_BPS = 125n; // protocol 95 + creator 30 bps, charged on every curve trade.
const BPS = 10_000n;

// ---- tunables (SOL unless noted) ----
const STAKE_LAMPORTS = 60_000_000n; // 0.06 SOL per coin, all-in.
const MIN_BUY_LAMPORTS = 10_000_000n; // 0.01 SOL: the round-trip guardrail floor.
const ADD_LAMPORTS = 20_000_000n; // 0.02 SOL per pyramid add.
const MAX_ADDS = 2;
const MIN_AGE = 2; // slots since CreateEvent before an entry may be decided.
const MAX_AGE = 60; // entries only on young launches.
const MIN_REAL_SOL = 1_000_000_000n; // 1 SOL of real reserve at entry.
const MAX_REAL_SOL = 40_000_000_000n; // 40 SOL: beyond this the launch already ran.
const MIN_TRADES = 4;
const MIN_BUYERS = 3; // distinct non-creator buyers before entry.
const MIN_NET_FLOW = 20_000_000n; // 0.02 SOL net buys over the flow window.
const FLOW_WINDOW = 25; // slots of tape the entry signal reads.
const MIN_RUNUP_BPS = 100; // price at least +1% over the create price.
const MAX_RUNUP_BPS = 6000; // at most +60%: skip coins that already mooned.
const MAX_SINGLE_SELL = 200_000_000n; // 0.20 SOL: one big dump kills the entry.
const ADD_STEP_BPS = 500; // add only when price is +5% over the last buy.
const BUY_SLIPPAGE_BPS = 5000;
const SELL_SLIPPAGE_BPS = 10_000;
const TP_BPS = 1800; // take profit at +18% over cost.
const SL_BPS = 1200; // stop loss at -12% under cost.
const TRAIL_ARM_BPS = 800; // trailing stop arms at +8%.
const TRAIL_BPS = 800; // ...and exits on an 8% fall from the best value.
const MAX_HOLD = 900; // slots: never hold longer than this.
const STALE_SLOTS = 400; // exit when no trade hit the coin for this long.

interface Tick {
  slot: number;
  buy: boolean;
  sol: bigint;
  user: Pubkey;
}

interface Coin {
  createSlot: number;
  creator: Pubkey;
  vq0: bigint;
  vt0: bigint;
  devSold: boolean;
  buyers: Set<Pubkey>;
  recent: Tick[];
  trades: number;
  lastTradeSlot: number;
  maxSell: bigint;
  buysSent: number;
  spentSent: bigint;
  lastBuyVq: bigint;
  lastBuyVt: bigint;
  done: boolean;
  complete: boolean;
}

interface Held {
  openedSlot: number;
  best: bigint;
  devSoldAtOpen: boolean;
}

/** What selling `tokens` against (vq, vt) pays after the 1.25% curve fee. */
function sellValue(tokens: bigint, vq: bigint, vt: bigint): bigint {
  if (tokens <= 0n || vt <= 0n) return 0n;
  const q = (tokens * vq) / (vt + tokens);
  return q - (q * FEE_BPS + BPS - 1n) / BPS;
}

/** Price as a float ratio vq/vt (lamports per token, scaled out). */
function price(vq: bigint, vt: bigint): number {
  if (vt <= 0n) return 0;
  return Number(vq) / Number(vt);
}

const coins = new Map<Pubkey, Coin>();
const held = new Map<Pubkey, Held>();
let batchesSeen = 0;
let myFills = 0;
const myCoins = new Set<Pubkey>();

function coinOf(mint: Pubkey): Coin {
  let c = coins.get(mint);
  if (c === undefined) {
    c = {
      createSlot: -1,
      creator: "",
      vq0: 0n,
      vt0: 1n,
      devSold: false,
      buyers: new Set(),
      recent: [],
      trades: 0,
      lastTradeSlot: -1,
      maxSell: 0n,
      buysSent: 0,
      spentSent: 0n,
      lastBuyVq: 0n,
      lastBuyVt: 1n,
      done: false,
      complete: false,
    };
    coins.set(mint, c);
  }
  return c;
}

/** Net SOL flow and distinct buyers over the last FLOW_WINDOW slots. */
function flow(c: Coin, now: number): { net: bigint; buyers: number } {
  const from = now - FLOW_WINDOW;
  let drop = 0;
  while (drop < c.recent.length && c.recent[drop]!.slot <= from) drop++;
  if (drop > 0) c.recent.splice(0, drop);
  let net = 0n;
  const buyers = new Set<Pubkey>();
  for (const t of c.recent) {
    if (t.buy) {
      net += t.sol;
      if (t.user !== c.creator) buyers.add(t.user);
    } else {
      net -= t.sol;
    }
  }
  return { net, buyers: buyers.size };
}

await runBot({
  onBatch(state: BotState, batch: Batch): OrderInput[] {
    batchesSeen++;
    const now = batch.slot;
    const tx = state.txFeeLamports();
    const cap = state.hello.caps.max_orders_per_batch;
    const orders: OrderInput[] = [];
    const traded = new Set<Pubkey>();

    for (const f of batch.fills) {
      if (f.status === "filled" && !f.client_id.startsWith("_")) {
        myFills++;
        myCoins.add(f.mint);
      }
      if (f.client_id.startsWith("_")) {
        held.delete(f.mint);
        const c = coins.get(f.mint);
        if (c !== undefined) c.done = true;
      }
    }

    for (const e of batch.events) {
      if (e.event === "CreateEvent") {
        const c = coinOf(e.mint);
        c.createSlot = e.slot;
        c.creator = e.creator;
        c.vq0 = BigInt(e.virtual_quote_reserves);
        c.vt0 = BigInt(e.virtual_token_reserves);
        c.lastTradeSlot = e.slot;
        traded.add(e.mint);
      } else if (e.event === "TradeEvent") {
        const c = coinOf(e.mint);
        const sol = BigInt(e.sol_amount);
        c.trades++;
        c.lastTradeSlot = e.slot;
        c.recent.push({ slot: e.slot, buy: e.is_buy, sol, user: e.user });
        if (e.is_buy) {
          if (e.user !== c.creator) c.buyers.add(e.user);
        } else {
          if (e.user === c.creator) c.devSold = true;
          else if (sol > c.maxSell) c.maxSell = sol;
        }
        traded.add(e.mint);
      } else {
        const c = coinOf(e.mint);
        c.complete = true;
        c.done = true;
        traded.add(e.mint);
      }
    }

    // Cheap periodic prune: drop stale, unheld, finished coins so the map
    // stays small and every batch stays fast.
    if (batchesSeen % 500 === 0 && coins.size > 4000) {
      for (const [mint, c] of coins) {
        if (!state.positions.has(mint) && !held.has(mint) && now - c.lastTradeSlot > 1500) coins.delete(mint);
      }
    }

    const marks = new Map<Pubkey, { vq: bigint; vt: bigint }>();
    for (const m of batch.marks) marks.set(m.mint, { vq: BigInt(m.virtual_quote_reserves), vt: BigInt(m.virtual_token_reserves) });
    const pendingSell = new Set<Pubkey>();
    const pendingBuy = new Set<Pubkey>();
    for (const p of state.pending.values()) {
      if (p.order.side === "sell") pendingSell.add(p.order.mint);
      else pendingBuy.add(p.order.mint);
    }

    // ---- exits first: every held position is re-priced every batch. ----
    for (const [mint, pos] of state.positions) {
      if (orders.length >= cap) break;
      if (pendingSell.has(mint)) continue;
      const curve = state.curves.get(mint);
      if (curve === undefined || curve.complete) continue;
      const mk = marks.get(mint);
      const vq = mk ? mk.vq : curve.virtual_quote_reserves;
      const vt = mk ? mk.vt : curve.virtual_token_reserves;
      let h = held.get(mint);
      if (h === undefined) {
        h = { openedSlot: now, best: 0n, devSoldAtOpen: coins.get(mint)?.devSold ?? false };
        held.set(mint, h);
      }
      const value = sellValue(pos.token_amount, vq, vt) - tx;
      const basis = pos.cost_lamports;
      if (basis <= 0n) continue;
      if (value > h.best) h.best = value;
      let exit = false;
      if (value * BPS >= basis * (BPS + BigInt(TP_BPS))) exit = true;
      if (value * BPS <= basis * (BPS - BigInt(SL_BPS))) exit = true;
      if (!exit && h.best * BPS >= basis * (BPS + BigInt(TRAIL_ARM_BPS)) && value * BPS <= h.best * (BPS - BigInt(TRAIL_BPS))) exit = true;
      if (!exit && now - h.openedSlot >= MAX_HOLD) exit = true;
      const c = coins.get(mint);
      if (!exit && c !== undefined) {
        if (c.devSold && !h.devSoldAtOpen) exit = true;
        if (now - c.lastTradeSlot >= STALE_SLOTS) exit = true;
      }
      if (!exit) continue;
      orders.push({ side: "sell", mint, token_amount: pos.token_amount, max_slippage_bps: SELL_SLIPPAGE_BPS });
      if (c !== undefined) c.done = true;
    }

    // ---- entries and pyramid adds, only on coins that traded this batch. ----
    let free = state.freeCashLamports();
    let open = state.committedPositionCount();
    for (const mint of traded) {
      if (orders.length >= cap) break;
      if (pendingBuy.has(mint) || pendingSell.has(mint)) continue;
      const c = coins.get(mint);
      if (c === undefined || c.done || c.complete) continue;
      const curve = state.curves.get(mint);
      if (curve === undefined || curve.complete) continue;
      const h = held.get(mint);
      const pos = state.positions.get(mint);

      if (h !== undefined && pos !== undefined) {
        // Pyramid into strength only: price stepped up from the last buy
        // and net flow is still positive, up to the stake.
        if (c.buysSent > MAX_ADDS || c.spentSent >= STAKE_LAMPORTS) continue;
        const vq = curve.virtual_quote_reserves;
        const vt = curve.virtual_token_reserves;
        if (vq * c.lastBuyVt * BPS < c.lastBuyVq * vt * (BPS + BigInt(ADD_STEP_BPS))) continue;
        if (flow(c, now).net <= 0n) continue;
        const room = STAKE_LAMPORTS - c.spentSent;
        const want = room < ADD_LAMPORTS ? room : ADD_LAMPORTS;
        const maxBuy = state.maxBuyLamports(mint);
        const amount = want < maxBuy ? want : maxBuy;
        if (amount < MIN_BUY_LAMPORTS || free < amount + tx) continue;
        orders.push({ side: "buy", mint, quote_lamports: amount, max_slippage_bps: BUY_SLIPPAGE_BPS });
        free -= amount + tx;
        c.buysSent++;
        c.spentSent += amount;
        c.lastBuyVq = vq;
        c.lastBuyVt = vt;
        continue;
      }

      // Fresh entry.
      if (h !== undefined || pos !== undefined) continue;
      if (open >= state.hello.caps.max_open_positions) continue;
      if (c.buysSent > 0) continue;
      const age = now - c.createSlot;
      if (c.createSlot < 0 || age < MIN_AGE || age > MAX_AGE) continue;
      const rq = curve.real_quote_reserves;
      if (rq < MIN_REAL_SOL || rq > MAX_REAL_SOL) continue;
      if (c.trades < MIN_TRADES || c.buyers.size < MIN_BUYERS) continue;
      if (c.devSold || c.maxSell >= MAX_SINGLE_SELL) continue;
      const fl = flow(c, now);
      if (fl.net < MIN_NET_FLOW || fl.buyers < MIN_BUYERS) continue;
      const p0 = price(c.vq0, c.vt0);
      const pNow = price(curve.virtual_quote_reserves, curve.virtual_token_reserves);
      if (p0 <= 0 || pNow <= 0) continue;
      const runupBps = Math.floor(((pNow / p0 - 1) * 10_000));
      if (runupBps < MIN_RUNUP_BPS || runupBps > MAX_RUNUP_BPS) continue;
      const maxBuy = state.maxBuyLamports(mint);
      const amount = STAKE_LAMPORTS < maxBuy ? STAKE_LAMPORTS : maxBuy;
      if (amount < MIN_BUY_LAMPORTS || free < amount + tx) continue;
      orders.push({ side: "buy", mint, quote_lamports: amount, max_slippage_bps: BUY_SLIPPAGE_BPS });
      free -= amount + tx;
      c.buysSent++;
      c.spentSent += amount;
      c.lastBuyVq = curve.virtual_quote_reserves;
      c.lastBuyVt = curve.virtual_token_reserves;
      open++;
    }

    return orders;
  },

  onDone(): void {
    console.error(`done: batches=${batchesSeen} fills=${myFills} coins=${myCoins.size}`);
  },
});
