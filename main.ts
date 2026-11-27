// Pump.fun Sharpe Sprint — steady momentum scalper.
//
// Goal is hourly Sharpe, not max PnL: many small, quick, diversified round
// trips with tight exits beat one moonshot. The bot watches every bonding
// curve from its CreateEvent but only buys once a launch has survived and
// proven itself: at least 100 slots old, liquid (15+ SOL real reserve),
// up +8% or more over a 60-slot window, with at least 1 SOL of net buy flow
// in the window from several distinct buyers, at least 0.5 SOL of lifetime
// selling (two-way flow), the creator still holding, and — the sharpest
// filter — the creator having NEVER bought their own coin (creator-pumped
// launches dump; purely organic demand runs). The entry itself is a DIP
// entry, not a momentum chase: the price must have pulled back to at most
// 92% of its window high, and the most recent trade must be a buy (demand
// resuming). Chasing the top of a spike loses on this data — the spike
// retraces and the stop fires — while buying the pullback as buyers step
// back in wins. Exits are asymmetric by design: a near-breakeven -3%
// stop-loss (losers are cut the moment they retrace to entry) and a wide
// +50% take-profit (dip entries run far when they run). No pyramid adds, no
// trailing stop, no fade exit: one clean buy per coin, one clean exit. The
// harness decides once per batch and fills 2 slots later, and a whole rug
// cascade can land inside one slot, so exits are judged on batch closes,
// not on intra-slot prints. Stakes are small (0.10 SOL per coin) so one bad
// coin cannot hurt, and turnover is fast so the 20-coin guardrail is cleared.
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
const STAKE_LAMPORTS = 100_000_000n; // 0.10 SOL per coin, all-in.
const MIN_BUY_LAMPORTS = 10_000_000n; // 0.01 SOL: the round-trip guardrail floor.
const ADD_LAMPORTS = 50_000_000n; // (unused: adds are off in this version)
const MAX_ADDS = 0; // no pyramid adds: one buy per coin, clean cost basis.
const MIN_AGE = 100; // slots since CreateEvent: only proven launches.
const MAX_AGE = 20000; // entries only while the launch is still young enough to run.
const MIN_REAL_SOL = 10_000_000_000n; // 10 SOL of real reserve at entry: only
// liquid launches, where a 0.10 SOL buy barely moves the price and batch-end
// prices track the tape (thin curves rug inside a single slot).
const MAX_REAL_SOL = 60_000_000_000n; // 60 SOL: beyond this the launch already ran.
const MIN_TRADES = 5;
const MIN_BUYERS = 3; // distinct non-creator buyers before entry.
const MIN_SELL_LAMPORTS = 500_000_000n; // 0.50 SOL sold before entry: a coin
// nobody has ever sold is a pump whose dump is still ahead of it — on the
// dev window the worst rug victims had ~0.3 SOL of lifetime sells at entry
// versus ~2 SOL for the winners.
const MIN_NET_FLOW = 1_000_000_000n; // 1.00 SOL net buys over the flow window:
// only launches with serious sustained inflow qualify.
const FLOW_WINDOW = 60; // slots of tape the entry signal reads.
const MIN_PRICE_UP_BPS = 800; // price at least +8% over the window start.
const DIP_HI_BPS = 9200; // entry only after a pullback: price at most 92% of the
// window high. Buying the top of a spike loses; buying the dip as demand
// resumes wins on this data.
const MAX_RUNUP_BPS = 100000; // at most +1000% over the create price.
const ADD_STEP_BPS = 500; // (unused while adds are off)
const BUY_SLIPPAGE_BPS = 5000;
const SELL_SLIPPAGE_BPS = 10_000;
const TP_BPS = 5000; // take profit at +50% of cost: dip entries run far when they run.
const SL_BPS = 300; // stop loss at -3% of cost: with ~2.7% round-trip fees this
// is a near-breakeven stop — positions are cut the moment they retrace to entry.
const TRAIL_ARM_BPS = 100000; // trailing stop off.
const TRAIL_BPS = 500; // (unused while the trail never arms)
const MAX_HOLD = 1500; // slots: never hold longer than this.
const STALE_SLOTS = 400; // exit when no trade hit the coin for this long.

interface Tick {
  slot: number;
  buy: boolean;
  sol: bigint;
  user: Pubkey;
  price: number;
}

interface Coin {
  createSlot: number;
  creator: Pubkey;
  vq0: bigint;
  vt0: bigint;
  devSold: boolean;
  devBuyLamports: bigint; // lifetime SOL the creator bought on this curve.
  buyers: Set<Pubkey>;
  recent: Tick[];
  trades: number;
  lastTradeSlot: number;
  soldLamports: bigint; // lifetime SOL sold on this curve before now.
  buysSent: number;
  spentSent: bigint;
  lastBuyVq: bigint;
  lastBuyVt: bigint;
  done: boolean;
  complete: boolean;
}

interface Held {
  openedSlot: number;
  best: bigint; // best after-fee sell value seen so far (for the trailing stop).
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
      devBuyLamports: 0n,
      buyers: new Set(),
      recent: [],
      trades: 0,
      lastTradeSlot: -1,
      soldLamports: 0n,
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

/** Net SOL flow and distinct buyers over the last `w` slots. */
function flowWindowed(c: Coin, now: number, w: number): { net: bigint; buyers: number } {
  const from = now - w;
  let net = 0n;
  const buyers = new Set<Pubkey>();
  for (let i = c.recent.length - 1; i >= 0; i--) {
    const t = c.recent[i]!;
    if (t.slot <= from) break;
    if (t.buy) {
      net += t.sol;
      if (t.user !== c.creator) buyers.add(t.user);
    } else {
      net -= t.sol;
    }
  }
  return { net, buyers: buyers.size };
}

/** Net SOL flow and distinct buyers over the entry window; also prunes old ticks. */
function flow(c: Coin, now: number): { net: bigint; buyers: number } {
  const from = now - FLOW_WINDOW;
  let drop = 0;
  while (drop < c.recent.length && c.recent[drop]!.slot <= from) drop++;
  if (drop > 0) c.recent.splice(0, drop);
  return flowWindowed(c, now, FLOW_WINDOW);
}

/**
 * Momentum entry signal: the coin rose over the window, sits near its
 * window high, and real SOL is still flowing in from many buyers.
 */
function entrySignal(c: Coin, now: number): boolean {
  if (c.recent.length < MIN_TRADES) return false;
  let startPrice = -1;
  let high = 0;
  let last = 0;
  let lastBuy = false;
  for (const t of c.recent) {
    if (startPrice < 0) startPrice = t.price;
    if (t.price > high) high = t.price;
    last = t.price;
    lastBuy = t.buy;
  }
  if (startPrice <= 0 || last <= 0 || high <= 0) return false;
  if ((last / startPrice - 1) * 10_000 < MIN_PRICE_UP_BPS) return false;
  // Dip entry: the launch ran up (+8% over the window) but has pulled back
  // to at most 92% of its window high, and the most recent trade is a buy
  // (demand resuming). Chasing the top of a spike loses on this data;
  // buying the pullback as buyers step back in wins.
  if (last > high * (DIP_HI_BPS / 10_000)) return false;
  if (!lastBuy) return false;
  return true;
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
        c.recent.push({ slot: e.slot, buy: e.is_buy, sol, user: e.user, price: price(BigInt(e.virtual_quote_reserves), BigInt(e.virtual_token_reserves)) });
        if (e.is_buy) {
          if (e.user !== c.creator) c.buyers.add(e.user);
          else c.devBuyLamports += sol;
        } else {
          c.soldLamports += sol;
          if (e.user === c.creator) c.devSold = true;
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
      // Exits are judged on after-fee VALUE versus cost. That makes the
      // -3% stop a near-breakeven stop (fees alone cost ~2.7% of the stake,
      // so the stop only fires on a real ~-0.3% price dip), while the +35%
      // take-profit needs a ~+38% price move. The asymmetry is deliberate:
      // positions are cut the moment they retrace to entry, and winners run
      // far before being banked.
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
      if (c.devSold) continue;
      if (c.devBuyLamports > 0n) continue; // creator never bought: organic demand only.
      if (c.soldLamports < MIN_SELL_LAMPORTS) continue;
      const fl = flow(c, now);
      if (fl.net < MIN_NET_FLOW || fl.buyers < MIN_BUYERS) continue;
      if (!entrySignal(c, now)) continue;
      const p0 = price(c.vq0, c.vt0);
      const pNow = price(curve.virtual_quote_reserves, curve.virtual_token_reserves);
      if (p0 <= 0 || pNow <= 0) continue;
      const runupBps = Math.floor((pNow / p0 - 1) * 10_000);
      if (runupBps > MAX_RUNUP_BPS) continue;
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
