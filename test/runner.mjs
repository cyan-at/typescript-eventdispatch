// The conformance runner (spec conformance/README.md), without any file
// or process access: the command line (conformance.mjs) and the browser
// (browser.mjs) feed it the scenarios.
import {
  BlackboardQueueCVED, CSBQCVED, CSRelease, CSWait, CommonEvent, CompositeSemaphore, EventDispatch, Handoff,
  Loggers, RecordingEvent, SimClockCSBQCVED, SimClockRecordingDispatch, SimEvent, WallClockRecordingDispatch,
} from "../dist/index.js";

export const IMPLEMENTED = new Set(["queue", "cs", "sim", "recording"]);
const ME = "typescript-eventdispatch";

// -- randomness and delays (stress mode) ------------------------------

function hash(s) {
  let h = 2166136261;
  for (let i = 0; i < s.length; i++) h = Math.imul(h ^ s.charCodeAt(i), 16777619);
  return h >>> 0;
}
let rngState = 1;
function rand() { // mulberry32
  let t = (rngState += 0x6d2b79f5);
  t = Math.imul(t ^ (t >>> 15), t | 1);
  t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
  return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
let STRESS = 0, MAX_DELAY = 5;
async function jitter() {
  if (STRESS === 0) return;
  const d = Math.floor(rand() * (MAX_DELAY + 1));
  if (d > 0) await sleep(d);
  else await null;
}

// -- comparison ---------------------------------------------------------

function same(a, b) {
  if (typeof a === "number" && typeof b === "number") return Math.abs(a - b) <= 1e-9;
  if (Array.isArray(a) || Array.isArray(b)) {
    return Array.isArray(a) && Array.isArray(b) && a.length === b.length && a.every((x, i) => same(x, b[i]));
  }
  if (a && b && typeof a === "object" && typeof b === "object") {
    const ka = Object.keys(a).sort(), kb = Object.keys(b).sort();
    return same(ka, kb) && ka.every((k) => same(a[k], b[k]));
  }
  return a === b;
}
const show = (v) => JSON.stringify(v);

// -- fixtures (spec conformance/fixtures.md) ----------------------------
// Events are classes registered on the blackboard by name; the world they
// trace into lives on the blackboard too (bb.fx_world).

class World {
  trace = [];
  latches = new Map();
  add(...e) { this.trace.push(e); }
  latch(key) {
    let l = this.latches.get(key);
    if (!l) {
      let open;
      const p = new Promise((r) => (open = r));
      l = { p, open };
      this.latches.set(key, l);
    }
    return l;
  }
  openAll() { for (const l of this.latches.values()) l.open(); }
}

const world = (ev) => ev.blackboard.fx_world;
const items = (v) => v.filter(Array.isArray);

/** Appends to the dispatch's queue and notifies its cv, as a producer would. */
function enqueue(bb, ed, list) {
  if (list.length === 0) return;
  bb[ed.queueName].push(...list.map((i) => [...i]));
  bb[ed.cvName].notifyAll();
}

class FxLog extends CommonEvent {
  async dispatch(_ed, tag) { await jitter(); world(this).add("dispatch", tag); }
  async finish(_ed, tag) { await jitter(); world(this).add("finish", tag); }
}
class FxThen extends CommonEvent {
  async dispatch(_ed, tag) { await jitter(); world(this).add("dispatch", tag); }
  async finish(ed, tag, ...rest) { await jitter(); world(this).add("finish", tag); enqueue(this.blackboard, ed, items(rest)); }
}
class FxId extends CommonEvent {
  async dispatch() { await jitter(); }
  async finish(_ed, tag) { await jitter(); world(this).add("id", tag, this.getId()); }
}
class FxFail extends CommonEvent {
  async dispatch(_ed, tag) {
    await jitter();
    world(this).add("dispatch", tag);
    throw new Error("FxFail: dispatch error (expected)");
  }
  async finish(_ed, tag) { await jitter(); world(this).add("finish", tag); }
}
class FxLatch extends CommonEvent {
  async dispatch(_ed, tag, key) { await jitter(); world(this).add("dispatch", tag); await world(this).latch(String(key)).p; }
  async finish(_ed, tag) { await jitter(); world(this).add("finish", tag); }
}
class FxSwitchOff extends CommonEvent {
  async dispatch(ed, tag) { await jitter(); world(this).add("dispatch", tag); ed.dispatchSwitch = false; }
  async finish(_ed, tag) { await jitter(); world(this).add("finish", tag); }
}
class FxFinishFail extends CommonEvent {
  async dispatch(_ed, tag) { await jitter(); world(this).add("dispatch", tag); }
  async finish(ed, tag, ...rest) {
    await jitter();
    enqueue(this.blackboard, ed, items(rest));
    world(this).add("finish", tag);
    throw new Error("FxFinishFail: finish error (expected)");
  }
}
// Sim events quote synchronously: no delay in dispatch.
class FxSim extends SimEvent {
  dispatch(_ed, _tag, duration) { return duration; }
  async finish(ed, tag, _d, ...rest) { await jitter(); world(this).add("finish", tag, ed.now); enqueue(this.blackboard, ed, items(rest)); }
}
class FxSimCancel extends SimEvent {
  dispatch(_ed, _tag, duration) { return duration; }
  async finish(ed, tag, _d, target) { await jitter(); world(this).add("finish", tag, ed.now); ed.cancel(target); }
}
class FxSimFinishFail extends SimEvent {
  dispatch(_ed, _tag, duration) { return duration; }
  async finish(ed, tag) {
    await jitter();
    world(this).add("finish", tag, ed.now);
    throw new Error("FxSimFinishFail: finish error (expected)");
  }
}
class FxRec extends RecordingEvent {
  dispatch(_ed, _tag, duration) { return duration; }
  async runOutcome(_ed, _tag, _duration, outcome, wake, actual) {
    await jitter();
    this.wake = wake;
    if (actual !== undefined && actual !== null) this.actualDuration = actual;
    return outcome;
  }
}
class FxRecPing extends RecordingEvent {
  dispatch() { return 1; }
  async runOutcome() { await jitter(); return "PONG"; }
}
class FxRecFail extends RecordingEvent {
  dispatch(_ed, _tag, duration) { return duration; }
  async runOutcome() { await jitter(); throw new Error("FxRecFail: run_outcome error (expected)"); }
}
class FxRecWall extends RecordingEvent {
  async runOutcome(_ed, _tag, outcome, wake) { await jitter(); this.wake = wake; return outcome; }
}
class FxRecWallWait extends RecordingEvent {
  async runOutcome(_ed, tag) {
    world(this).add("dispatch", tag);
    await this.waitPreempt();
    await jitter();
    return "STOPPED";
  }
  onPreempt() { this.wake = false; return { note: "stopped" }; }
}

const FIXTURES = {
  FxLog, FxThen, FxId, FxFail, FxLatch, FxSwitchOff, FxFinishFail, FxSim, FxSimCancel, FxSimFinishFail,
  FxRec, FxRecPing, FxRecFail, FxRecWall, FxRecWallWait, CSWait, CSRelease,
};

function blackboard() {
  const bb = { fx_world: new World() };
  for (const [name, cls] of Object.entries(FIXTURES)) bb[name] = cls;
  return bb;
}

// -- branches of trunk levels (fixtures.md#branches) ----------------------

class QueueGateOnce extends BlackboardQueueCVED {
  closedOnce = false;
  priorCb(bb) {
    if (!this.closedOnce) { this.closedOnce = true; return false; }
    return super.priorCb(bb);
  }
  postCb(bb) { bb.fx_world.add("post_cb"); }
  afterDrain(bb, gateOpen) { bb.fx_world.add("after_drain", gateOpen); }
}
class QueueRouted extends BlackboardQueueCVED {
  doDispatch(bb, item) {
    if (item.length > 0 && item[0] === "FxAlias") item = ["FxLog", ...item.slice(1)];
    return super.doDispatch(bb, item);
  }
}
class CSTraced extends CSBQCVED {
  priorCb(bb) { bb.fx_world.add("prior_cb"); return super.priorCb(bb); }
}
class SimStepped extends SimClockCSBQCVED {
  stepWorld(from, to) { this.blackboard.fx_world.add("step", from, to); }
}

const DISPATCHES = {
  "queue": BlackboardQueueCVED, "cs": CSBQCVED, "sim": SimClockCSBQCVED,
  "sim-recording": SimClockRecordingDispatch, "wall-recording": WallClockRecordingDispatch,
  "queue-gate-once": QueueGateOnce, "queue-routed": QueueRouted, "cs-traced": CSTraced, "sim-stepped": SimStepped,
};

function makeDispatch(kind, bb) {
  const cls = DISPATCHES[kind];
  if (!cls) throw new Error(`unknown dispatch ${kind}`);
  const d = new cls(bb, "fx");
  d.logger = Loggers.discard;
  return d;
}

// -- expectations ---------------------------------------------------------

function indexOf(trace, entry) { return trace.findIndex((t) => same(t, entry)); }

function checkTrace(trace, exp) {
  if ("equals" in exp && !same(trace, exp.equals)) return `trace != expected\n  got:  ${show(trace)}\n  want: ${show(exp.equals)}`;
  for (const e of exp.contains ?? []) if (indexOf(trace, e) < 0) return `trace missing ${show(e)} (trace: ${show(trace)})`;
  for (const e of exp.absent ?? []) if (indexOf(trace, e) >= 0) return `trace has ${show(e)} (trace: ${show(trace)})`;
  for (const [x, y] of exp.order ?? []) {
    const a = indexOf(trace, x), b = indexOf(trace, y);
    if (a < 0 || b < 0 || a >= b) return `order ${show(x)} < ${show(y)} violated (trace: ${show(trace)})`;
  }
  if ("length" in exp && trace.length !== exp.length) return `trace length ${trace.length} != ${exp.length} (trace: ${show(trace)})`;
  return null;
}

function checkRecords(records, exp) {
  const want = exp.equals ?? [];
  if (records.length !== want.length) return `${records.length} records, want ${want.length}: ${show(records)}`;
  for (let i = 0; i < want.length; i++) {
    const r = records[i];
    for (const [k, v] of Object.entries(want[i])) {
      if (k === "$present") { for (const f of v) if (!(f in r)) return `record ${i} lacks ${f}: ${show(r)}`; continue; }
      if (k === "$absent") { for (const f of v) if (f in r) return `record ${i} has ${f}: ${show(r)}`; continue; }
      if (!same(r[k], v)) return `record ${i} ${k} = ${show(r[k])}, want ${show(v)}: ${show(r)}`;
    }
  }
  return null;
}

// -- dispatch scenarios --------------------------------------------------

async function settleOn(signature, queueLength) {
  const deadline = Date.now() + 5000;
  let last = "", stable = 0;
  while (Date.now() < deadline) {
    const sig = signature();
    stable = sig === last ? stable + 1 : 0;
    last = sig;
    if (stable >= 15 && queueLength() === 0) return null;
    await sleep(10);
  }
  return `did not settle: queue, trace, records, live, scheduled = ${last}`;
}

/** `core`: an EventDispatch with no queue; dispatch_direct calls its dispatch (trunk.md#eventdispatch). */
async function runCore(sc) {
  const bb = blackboard();
  const w = bb.fx_world;
  const ed = new EventDispatch(bb, "fx_dispatch");
  ed.logger = Loggers.discard;
  const signature = () => show([0, w.trace.length, 0, ed.liveEvents, 0]);
  try {
    for (const st of sc.steps) {
      await jitter();
      let err = null;
      switch (st.op) {
        case "dispatch_direct": {
          const cls = bb[st.item[0]];
          const [ctorArgs, dispatchArgs] = cls.deserialize(ed, bb, st.item.slice(1));
          try { ed.dispatch(new cls(...ctorArgs), ...dispatchArgs); } catch { /* refused: the switch is off */ }
          break;
        }
        case "settle": err = await settleOn(signature, () => 0); break;
        case "switch": ed.dispatchSwitch = st.on; break;
        case "expect": err = (st.trace && checkTrace(w.trace, st.trace)) || null; break;
        default: err = `unknown op ${st.op} for core`;
      }
      if (err) return err;
    }
    return null;
  } finally {
    w.openAll();
  }
}

async function runDispatch(sc) {
  if (sc.dispatch === "core") return runCore(sc);
  const bb = blackboard();
  const w = bb.fx_world;
  const d = makeDispatch(sc.dispatch, bb);
  const records = () => d.recordings?.snapshot() ?? [];
  const signature = () => show([d.queueLength, w.trace.length, records().length, d.liveEvents, d.scheduledEvents ?? 0]);
  async function step(st) {
    await jitter();
    switch (st.op) {
      case "inject": d.enqueue(...st.items.map((i) => [...i])); return null;
      case "settle": return settleOn(signature, () => d.queueLength);
      case "release_latch": w.latch(String(st.key)).open(); return null;
      case "switch": d.dispatchSwitch = st.on; return null;
      case "clear_cs_waits": d.clearCsWaits(bb, st.key ?? undefined); return null;
      case "cancel": d.cancel(st.event_id); return null;
      case "expect":
        return (st.trace && checkTrace(w.trace, st.trace)) || (st.records && checkRecords(records(), st.records)) || null;
      default: return `unknown op ${st.op}`;
    }
  }
  d.start();
  try {
    for (const st of sc.steps) {
      const err = await step(st);
      if (err) return err;
    }
    return null;
  } finally {
    w.openAll();
    d.clearCsWaits?.(bb);
    for (const id of d.runningRecordings ?? []) d.cancel(id);
    d.stop();
    const stopped = await Promise.race([d.join().then(() => true), sleep(2000).then(() => false)]);
    if (!stopped) return "dispatch did not stop"; // eslint-disable-line no-unsafe-finally
  }
}

// -- composite semaphore unit scenarios ------------------------------------

async function runUnit(sc) {
  const cs = new CompositeSemaphore(sc.keys);
  const waiters = new Map();
  async function op(st) {
    switch (st.op) {
      case "acquire": {
        const w = { done: false, value: undefined, error: undefined };
        let registered;
        const reg = new Promise((r) => (registered = r));
        w.promise = cs.acquire(st.id, () => registered()).then(
          (v) => { w.done = true; w.value = v; },
          (e) => { w.done = true; w.error = e; },
        );
        await Promise.race([reg, w.promise, sleep(5000)]);
        if (st.expect_error) return w.error ? null : `acquire ${st.id} should fail`;
        if (w.error) return `acquire ${st.id} failed: ${w.error}`;
        waiters.set(st.id, w);
        return null;
      }
      case "release": await cs.release(st.key, st.status ?? null); return null;
      case "add_left": await cs.addLeft(st.key); return null;
      case "clear_left": await cs.clearLeft(st.key); return null;
      case "forget": waiters.delete(st.id); return null;
      case "repeat":
        for (let i = 0; i < st.n; i++) for (const s of st.steps) { const e = await op(s); if (e) return e; }
        return null;
      case "expect":
        for (const id of st.released ?? []) {
          const w = waiters.get(id);
          await Promise.race([w.promise, sleep(200)]);
          if (!w.done) return `${id} not released`;
          if ("status" in st && !same(w.value, st.status)) return `${id} status ${show(w.value)}, want ${show(st.status)}`;
        }
        for (const id of st.waiting ?? []) {
          const w = waiters.get(id);
          await sleep(20);
          if (w.done) return `${id} released early`;
        }
        return null;
      default: return `unknown op ${st.op}`;
    }
  }
  try {
    for (const st of sc.steps) { const e = await op(st); if (e) return e; }
    return null;
  } finally {
    cs.releaseAll(null);
  }
}

// -- running ------------------------------------------------------------------

/** Runs scenarios; returns counts and failure messages. */
export async function runScenarios(scenarios, { stress = 0, seed = "1", maxDelay = 5, only = "", log = () => {} } = {}) {
  STRESS = stress;
  MAX_DELAY = maxDelay;
  Handoff.hook = stress > 0 ? () => jitter() : null;
  let passed = 0, skipped = 0, expected = 0;
  const failures = [];
  try {
    for (const sc of [...scenarios].sort((a, b) => (a.id < b.id ? -1 : 1))) {
      if (only && !sc.id.startsWith(only)) continue;
      if (!IMPLEMENTED.has(sc.profile)) { skipped++; continue; }
      const divergent = sc.divergences && ME in sc.divergences;
      let err = null;
      const reps = stress > 0 ? stress : 1;
      for (let rep = 0; rep < reps && !err; rep++) {
        rngState = hash(`${seed}:${sc.id}:${rep}`);
        err = sc.unit === "composite_semaphore" ? await runUnit(sc) : await runDispatch(sc);
        if (err && stress > 0) err = `rep ${rep} (seed ${seed}): ${err}`;
      }
      if (divergent) {
        if (err) { expected++; log(`xfail ${sc.id}`); }
        else failures.push(`${sc.id}: listed as a divergence but passes; remove the entry`);
      } else if (err) {
        failures.push(`${sc.id}: ${err}`);
        log(`FAIL  ${sc.id}`);
      } else {
        passed++;
        log(`ok    ${sc.id}`);
      }
    }
  } finally {
    Handoff.hook = null;
  }
  return { passed, failures, expected, skipped };
}
