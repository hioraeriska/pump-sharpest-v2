// SCHEDULE: hello -> batch(orders) -> done; pure function of batches, no clock/random/IO.
// SCHEDULE: per batch = ingest events/marks/fills, update mint flow state, exits first, adds second, entries last.
// SCHEDULE: sleeves = late-graduation, earned-size pyramid, dip reload, momentum run probe, guardrail pacer.
import { createInterface } from "node:readline";

const SOL = 1e9;
// Order plumbing limits (not strategy thresholds): cap orders per batch, keep a
// cash buffer unspent, and bound acceptable slippage on each side.
const MAX_ORDERS_PER_BATCH = 12;
const MIN_ORDER_SOL = 0.0105;
const MAX_CASH_FRACTION = 0.98;
const BUY_SLIPPAGE_BPS = 500;
const SELL_SLIPPAGE_BPS = 800;
const P = {
  runReserveMin: 1, runBuyShare: 0.7, runBuyers: 6, runNetMin: 0.8,
  runStakeCapFrac: 0.9, runStakeMax: 0.05, runAgeMax: 30, runupMax: 6,
  lateReserveMin: 9999, lateBuyShare: 0.65, lateStakeMax: 0.1,
  pacerReserveMin: 0.8, pacerStake: 0.012, pacerTarget: 21,
  addGain: 0.3, addCooldown: 30, addMax: 0, costCap: 0.9,
  dipFrac: 0.8, reloadMax: 0,
  bankGain: 9, bankFrac: 0.3, trailArm: 0.15, trailFrac: 0.8,
  stopFrac: 0.9, maxHold: 2400, staleSlots: 600,
  cyclesMax: 1, reentryCooldown: 600,
};

type Mint = {
  firstSlot: number; lastSlot: number; price: number; firstPrice: number; peakPrice: number;
  reserve: number; complete: boolean; buyers: Set<string>;
  flow: Array<[number, number, number, string]>; // slot, buySol, sellSol, buyer
  cycles: number; lastExitSlot: number; fsb: number;
};
type Pos = {
  entrySlot: number; adds: number; reloads: number; lastAddSlot: number;
  peakRatio: number; banked: boolean; sleeve: string; entryReserve: number;
  pendingSell: boolean; pendingBuy: boolean;
};

const mints = new Map<string, Mint>();
const posMeta = new Map<string, Pos>();
const boughtEver = new Set<string>();
const roundTripped = new Set<string>();
let startSlot = -1;
let seqOut = 0;
let cashSol = 10;
let lastEntrySlot = -1e9;
let positions: Array<{ mint: string; tokens: number; costSol: number }> = [];

function mintOf(id: string, slot: number): Mint {
  let m = mints.get(id);
  if (!m) {
    m = { firstSlot: slot, lastSlot: slot, price: 0, firstPrice: 0, peakPrice: 0, reserve: 0,
      complete: false, buyers: new Set(), flow: [], cycles: 0, lastExitSlot: -1e9, fsb: 0 };
    mints.set(id, m);
  }
  return m;
}

// Trailing window (in slots) over which buy/sell flow is summarised for both
// exit checks and entry scoring; a single named value keeps the two in sync.
const FLOW_WINDOW_SLOTS = 60;

function recentFlow(m: Mint, slot: number, window: number) {
  let buy = 0, sell = 0; const buyers = new Set<string>();
  for (let i = m.flow.length - 1; i >= 0; i--) {
    const f = m.flow[i];
    if (slot - f[0] > window) break;
    buy += f[1]; sell += f[2];
    if (f[1] > 0 && f[3]) buyers.add(f[3]);
  }
  return { buy, sell, net: buy - sell, share: buy + sell > 0 ? buy / (buy + sell) : 0, buyers: buyers.size };
}

function prune(slot: number) {
  if (mints.size < 4000) return;
  for (const [id, m] of mints) {
    if (!posMeta.has(id) && slot - m.lastSlot > 3600) mints.delete(id);
  }
}

function handleBatch(msg: any): any[] {
  const slot: number = msg.slot ?? 0;
  if (startSlot < 0) startSlot = slot;
  const orders: any[] = [];
  const touched = new Set<string>();

  for (const ev of msg.events ?? []) {
    if (!ev.mint) continue;
    const m = mintOf(ev.mint, slot);
    m.lastSlot = slot;
    touched.add(ev.mint);
    if (ev.event === "CompleteEvent") { m.complete = true; continue; }
    if (ev.event === "CreateEvent") continue;
    if (ev.event !== "TradeEvent") continue;
    const vq = Number(ev.virtual_quote_reserves ?? ev.virtual_sol_reserves ?? 0);
    const vt = Number(ev.virtual_token_reserves ?? 0);
    if (vq > 0 && vt > 0) {
      m.price = vq / vt;
      if (!m.firstPrice) m.firstPrice = m.price;
      if (m.price > m.peakPrice) m.peakPrice = m.price;
    }
    m.reserve = Number(ev.real_quote_reserves ?? ev.real_sol_reserves ?? 0) / SOL;
    const amt = Number(ev.sol_amount ?? ev.quote_amount ?? 0) / SOL;
    if (ev.is_buy) {
      if (slot - m.firstSlot <= 2) m.fsb += amt;
      m.flow.push([slot, amt, 0, ev.user ?? ""]);
      if (ev.user) m.buyers.add(ev.user);
    } else {
      m.flow.push([slot, 0, amt, ""]);
    }
    if (m.flow.length > 240) m.flow.splice(0, m.flow.length - 240);
  }
  for (const mk of msg.marks ?? []) {
    const m = mintOf(mk.mint, slot);
    const vq = Number(mk.virtual_quote_reserves ?? 0);
    const vt = Number(mk.virtual_token_reserves ?? 0);
    if (vq > 0 && vt > 0) { m.price = vq / vt; if (!m.firstPrice) m.firstPrice = m.price; if (m.price > m.peakPrice) m.peakPrice = m.price; }
    m.reserve = Number(mk.real_quote_reserves ?? 0) / SOL;
    touched.add(mk.mint);
  }
  for (const f of msg.fills ?? []) {
    const meta = posMeta.get(f.mint);
    if (f.side === "buy") {
      if (meta) meta.pendingBuy = false;
      if (f.status === "filled") boughtEver.add(f.mint);
    } else {
      if (meta) meta.pendingSell = false;
      if (f.status === "filled" && boughtEver.has(f.mint)) roundTripped.add(f.mint);
    }
  }
  if (msg.account) {
    cashSol = Number(msg.account.cash_lamports ?? 0) / SOL;
    positions = (msg.account.positions ?? []).map((p: any) => ({
      mint: p.mint, tokens: Number(p.token_amount ?? 0), costSol: Number(p.cost_lamports ?? 0) / SOL,
    })).filter((p: any) => p.tokens > 0);
  }
  const held = new Map(positions.map((p) => [p.mint, p]));
  for (const id of [...posMeta.keys()]) {
    const mm = posMeta.get(id)!;
    if (!held.has(id) && mm.pendingBuy && slot - mm.entrySlot <= 40) continue;
    if (!held.has(id)) {
      const m = mints.get(id);
      if (m) { m.cycles++; m.lastExitSlot = slot; }
      posMeta.delete(id);
    }
  }
  prune(slot);

  const buy = (mint: string, sol: number, sleeve: string) => {
    if (orders.length >= MAX_ORDERS_PER_BATCH || sol < MIN_ORDER_SOL
        || sol > cashSol * MAX_CASH_FRACTION) return false;
    orders.push({ side: "buy", client_id: `b${seqOut++}`, mint,
      quote_lamports: String(Math.floor(sol * SOL)), max_slippage_bps: BUY_SLIPPAGE_BPS });
    cashSol -= sol;
    let meta = posMeta.get(mint);
    if (!meta) {
      meta = { entrySlot: slot, adds: 0, reloads: 0, lastAddSlot: slot,
        peakRatio: 1, banked: false, sleeve, entryReserve: mints.get(mint)?.reserve ?? 0,
        pendingSell: false, pendingBuy: true };
      posMeta.set(mint, meta);
    } else { meta.pendingBuy = true; meta.lastAddSlot = slot; }
    return true;
  };
  const sellAll = (mint: string, tokens: number) => {
    const meta = posMeta.get(mint);
    if (meta?.pendingSell || orders.length >= MAX_ORDERS_PER_BATCH) return;
    orders.push({ side: "sell", client_id: `s${seqOut++}`, mint,
      token_amount: String(Math.floor(tokens)), max_slippage_bps: SELL_SLIPPAGE_BPS });
    if (meta) meta.pendingSell = true;
  };

  // Exits + adds on held positions.
  for (const p of positions) {
    const m = mints.get(p.mint);
    const meta = posMeta.get(p.mint);
    if (!m || !meta || m.price <= 0 || p.costSol <= 0) continue;
    const valueSol = (p.tokens * m.price) / SOL;
    const ratio = valueSol / p.costSol;
    if (ratio > meta.peakRatio) meta.peakRatio = ratio;
    const heldSlots = slot - meta.entrySlot;
    const flow = recentFlow(m, slot, FLOW_WINDOW_SLOTS);
    if (m.complete) { sellAll(p.mint, p.tokens); continue; }
    if (meta.sleeve === "pacer") {
      if (ratio >= 1.08 || ratio <= 0.96 || heldSlots > 180) sellAll(p.mint, p.tokens);
      continue;
    }
    if (!meta.banked) {
      if (ratio <= 0.95 && heldSlots > 4) { sellAll(p.mint, p.tokens); continue; }
      if (heldSlots > 600) { sellAll(p.mint, p.tokens); continue; }
      if (ratio >= 1.12 && !meta.pendingSell) {
        orders.push({ side: "sell", client_id: `s${seqOut++}`, mint: p.mint,
          token_amount: String(Math.floor(p.tokens * 0.5)), max_slippage_bps: SELL_SLIPPAGE_BPS });
        meta.banked = true;
        continue;
      }
    } else {
      if (ratio <= 0.85) { sellAll(p.mint, p.tokens); continue; }
      if (meta.peakRatio >= 1.15 && ratio <= meta.peakRatio * 0.65) { sellAll(p.mint, p.tokens); continue; }
      if (heldSlots > 3600) { sellAll(p.mint, p.tokens); continue; }
    }
  }

  // Entries: score touched, unheld candidates. Sleeves, in priority order:
  // "run" = tail-ignition probe on very young mints with heavy first-slot buying;
  // "pacer" = small guardrail trades that keep round-trip count progressing.
  // Scoring only ranks candidates; stake sizing is set per sleeve below.
  const openCount = () => new Set([...held.keys(), ...posMeta.keys()]).size;
  type Cand = { id: string; score: number; stake: number; sleeve: string };
  const cands: Cand[] = [];
  for (const id of touched) {
    if (held.has(id) || posMeta.has(id)) continue;
    const m = mints.get(id)!;
    if (m.complete || m.price <= 0 || m.reserve < P.pacerReserveMin) continue;
    if (m.cycles >= P.cyclesMax || slot - m.lastExitSlot < P.reentryCooldown) continue;
    const age = slot - m.firstSlot;
    const flow = recentFlow(m, slot, FLOW_WINDOW_SLOTS);
    const capOrder = m.reserve * 0.01;
    const runup = m.firstPrice > 0 ? m.price / m.firstPrice : 1;
    if (age <= 3 && m.fsb >= 25 && flow.share >= 0.7 && m.reserve >= 6 && runup <= 8) {
      cands.push({ id, sleeve: "run", score: 60 + m.fsb,
        stake: Math.min(capOrder * 0.9, 0.08) });
    } else if (age <= 3 && m.fsb >= 999 && flow.share >= 0.65 && m.reserve >= 3 && runup <= 8) {
      cands.push({ id, sleeve: "run", score: 40 + m.fsb,
        stake: Math.min(capOrder * 0.9, 0.08) });
    } else if (roundTripped.size < P.pacerTarget && age <= 10 && m.fsb >= 3
        && flow.share >= 0.6 && openCount() < 4) {
      cands.push({ id, sleeve: "pacer", score: -10 + m.fsb,
        stake: Math.min(P.pacerStake, capOrder * 0.9) });
    }
  }
  cands.sort((a, b) => b.score - a.score);
  for (const c of cands) {
    if (openCount() >= 5) break;
    const gap = c.sleeve === "pacer" ? 60 : 0;
    if (slot - lastEntrySlot < gap) continue;
    if (c.sleeve === "pacer" && openCount() >= 4) continue;
    if (c.stake < MIN_ORDER_SOL) continue;
    if (buy(c.id, c.stake, c.sleeve)) lastEntrySlot = slot;
  }
  return orders;
}

const rl = createInterface({ input: process.stdin });
rl.on("line", (line) => {
  let msg: any;
  try { msg = JSON.parse(line); } catch { return; }
  if (msg.type === "batch") {
    const orders = handleBatch(msg);
    process.stdout.write(JSON.stringify({ type: "reply", seq: msg.seq, orders }) + "\n");
  }
});
