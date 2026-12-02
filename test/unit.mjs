// Unit tests. Plain JavaScript over dist/, so the same file runs on
// Node (node test/unit.mjs), Deno (deno run -A ...) and Bun (bun ...).
import {
  BlackboardQueueCVED, CommonEvent, CompositeSemaphore, CSBQCVED, EventDispatch, Handoff, item, Loggers,
  MAX_EVENT_ID, RecordingEvent, RightWaitingError, SimClockCSBQCVED, SimClockRecordingDispatch, SimEvent,
  WallClockRecordingDispatch,
} from "../dist/index.js";

const tests = [];
const test = (name, fn) => tests.push({ name, fn });
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
function assert(cond, msg = "assertion failed") { if (!cond) throw new Error(msg); }
function eq(a, b, msg = "") {
  const sa = JSON.stringify(a), sb = JSON.stringify(b);
  if (sa !== sb) throw new Error(`${msg}\n  got:  ${sa}\n  want: ${sb}`);
}
async function until(cond, ms = 3000) {
  const end = Date.now() + ms;
  while (!cond()) {
    if (Date.now() > end) throw new Error("timed out");
    await sleep(5);
  }
}

/** An event class tracing `d:<tag>` and `f:<tag>` into `log`. */
function rec(log, { onDispatch, onFinish } = {}) {
  return class extends CommonEvent {
    async dispatch(ed, tag, ...rest) { log.push(`d:${tag}`); await onDispatch?.(ed, this, tag, ...rest); }
    async finish(ed, tag, ...rest) { log.push(`f:${tag}`); await onFinish?.(ed, this, tag, ...rest); }
  };
}

async function withDispatch(cls, body, events = {}) {
  const bb = { ...events };
  const d = new cls(bb, "t");
  d.logger = Loggers.discard;
  d.start();
  try { await body(d, bb); } finally {
    Handoff.hook = null;
    d.clearCsWaits?.(bb);
    d.stop();
    await d.join();
  }
}
const withQueue = (events, body) => withDispatch(BlackboardQueueCVED, body, events);
const withCS = (events, body) => withDispatch(CSBQCVED, body, events);

// -- core --------------------------------------------------------------------

test("EventDispatch: dispatch, then finish; ids come from a pool", async () => {
  const log = [];
  const bb = { A: rec(log) };
  const ed = new EventDispatch(bb, "core");
  ed.logger = Loggers.discard;
  assert(bb.core === ed, "registers itself on the blackboard");
  const ids = [];
  for (const tag of [1, 2]) {
    const id = ed.reserveEventId();
    ids.push(id);
    ed.dispatch(new bb.A(id, bb), tag);
  }
  await until(() => log.includes("f:2") && ed.liveEvents === 0);
  eq(ids, [0, 1]);
  eq(ed.reserveEventId(), 1, "released ids are reused");
});

test("EventDispatch: the switch refuses a dispatch", async () => {
  const ed = new EventDispatch({}, "core");
  ed.dispatchSwitch = false;
  let refused = false;
  try { ed.dispatch(new (rec([]))(0, {}), 1); } catch { refused = true; }
  assert(refused);
});

// -- queue -------------------------------------------------------------

test("finish enqueues the next event", () => {
  const log = [];
  return withQueue({ A: rec(log, { onFinish: (ed) => ed.enqueue(item("B", 2)) }), B: rec(log) }, async (d) => {
    d.enqueue(item("A", 1));
    await until(() => log.includes("f:2"));
    eq(log, ["d:1", "f:1", "d:2", "f:2"]);
  });
});

test("a producer may push onto <name>_queue and notify <name>_cv", () => {
  const log = [];
  return withQueue({ A: rec(log) }, async (_d, bb) => {
    bb.t_queue.push(item("A", 1));
    bb.t_cv.notifyAll();
    await until(() => log.includes("f:1"));
    assert(bb.t_dispatch !== undefined && typeof bb.t_hb === "boolean");
  });
});

test("dispatch never runs inside the drain", () => {
  // the whole batch is dispatched before any event's code runs, so an
  // event turning the switch off cannot drop the rest of its own batch
  const log = [];
  const ev = { Off: rec(log, { onDispatch: (ed) => { ed.dispatchSwitch = false; } }), Ok: rec(log) };
  return withQueue(ev, async (d) => {
    d.enqueue(item("Off", 1), item("Ok", 2));
    await until(() => log.includes("f:2"));
  });
});

test("a dispatch error skips finish and releases the event", () => {
  const log = [];
  const ev = { Bad: rec(log, { onDispatch: () => { throw new Error("boom"); } }), Ok: rec(log) };
  return withQueue(ev, async (d) => {
    d.enqueue(item("Bad", 1), item("Ok", 2));
    await until(() => log.includes("f:2") && d.liveEvents === 0);
    assert(!log.includes("f:1"));
  });
});

test("a synchronous throw in dispatch is caught too", () => {
  const log = [];
  class Bad extends CommonEvent { dispatch() { throw new Error("sync boom"); } finish() { log.push("f"); } }
  return withQueue({ Bad, Ok: rec(log) }, async (d) => {
    d.enqueue(item("Bad", 1), item("Ok", 2));
    await until(() => log.includes("f:2") && d.liveEvents === 0);
    assert(!log.includes("f"));
  });
});

test("a finish error is logged and the dispatch carries on", () => {
  const log = [];
  return withQueue({ Bad: rec(log, { onFinish: () => { throw new Error("boom"); } }), Ok: rec(log) }, async (d) => {
    d.enqueue(item("Bad", 1));
    await until(() => d.liveEvents === 0 && log.includes("f:1"));
    d.enqueue(item("Ok", 2));
    await until(() => log.includes("f:2"));
  });
});

test("unknown, empty and token-less items are dropped", () => {
  const log = [];
  return withQueue({ Ok: rec(log), notAnEvent: 7 }, async (d) => {
    d.enqueue(item("Nope", 1), [], [42], item("notAnEvent", 2), item("Ok"), item("Ok", 3));
    await until(() => log.includes("f:3"));
    eq(log, ["d:3", "f:3"]);
  });
});

test("the switch drops items while off", () => {
  const log = [];
  return withQueue({ Ok: rec(log) }, async (d) => {
    d.dispatchSwitch = false;
    d.enqueue(item("Ok", 1));
    await sleep(50);
    eq(log, []);
    d.dispatchSwitch = true;
    d.enqueue(item("Ok", 2));
    await until(() => log.includes("f:2"));
    assert(!log.includes("d:1"));
  });
});

test("event ids wrap at 30000", () => {
  const ids = [];
  class Id extends CommonEvent { dispatch() {} finish() { ids.push(this.getId()); } }
  return withQueue({ Id }, async (d) => {
    d.enqueue(...Array.from({ length: MAX_EVENT_ID + 2 }, () => item("Id", 0)));
    await until(() => ids.length === MAX_EVENT_ID + 2, 20000);
    eq(new Set(ids).size, MAX_EVENT_ID);
    eq(ids.filter((i) => i < 2).length, 4);
  });
});

test("stop ends the loop", async () => {
  const d = new BlackboardQueueCVED({}, "t");
  d.start();
  d.stop();
  await Promise.race([d.join(), sleep(1000).then(() => { throw new Error("did not stop"); })]);
});

test("run(blackboard) can be driven directly, ended by <name>_hb", async () => {
  const log = [];
  const bb = { A: rec(log) };
  const d = new BlackboardQueueCVED(bb, "t");
  const running = d.run(bb);
  d.enqueue(item("A", 1));
  await until(() => log.includes("f:1"));
  bb.t_hb = false;
  bb.t_cv.notifyAll();
  await running;
});

// -- branches: hooks reach the outermost class -------------------------------

test("a branch's hooks run: priorCb closes the gate, afterDrain sees the verdict", async () => {
  const log = [], seen = [];
  class Gated extends BlackboardQueueCVED {
    n = 0;
    priorCb(bb) { return ++this.n === 1 ? false : super.priorCb(bb); }
    afterDrain(_bb, open) { seen.push(open); }
  }
  await withDispatch(Gated, async (d) => {
    d.enqueue(item("A", 1)); // the first cycle is gated; the next drains
    await until(() => log.includes("f:1"));
    eq(seen.slice(0, 2), [false, true]);
  }, { A: rec(log) });
});

test("a branch's doDispatch routes items", async () => {
  const log = [];
  class Routed extends BlackboardQueueCVED {
    doDispatch(bb, it) { return super.doDispatch(bb, it[0] === "Alias" ? ["A", ...it.slice(1)] : it); }
  }
  await withDispatch(Routed, async (d) => {
    d.enqueue(item("Alias", 1));
    await until(() => log.includes("f:1"));
  }, { A: rec(log) });
});

test("two dispatches share one blackboard and route to each other", async () => {
  const log = [];
  const bb = { A: rec(log, { onFinish: (_ed, ev) => ev.blackboard.two_dispatch.enqueue(item("B", 2)) }), B: rec(log) };
  const one = new BlackboardQueueCVED(bb, "one"), two = new BlackboardQueueCVED(bb, "two");
  one.start(); two.start();
  one.enqueue(item("A", 1));
  await until(() => log.includes("f:2"));
  one.stop(); two.stop();
  await one.join(); await two.join();
});

// -- composite semaphore ---------------------------------------------------

test("a round needs every left", async () => {
  const cs = new CompositeSemaphore(["a", "b"]);
  let got;
  const p = cs.acquire("r").then((v) => (got = v));
  await until(() => cs.waiting("r"));
  await cs.release("a", 7);
  await sleep(20);
  eq(got, undefined);
  await cs.release("b", 7);
  await p;
  eq(got, 7);
});

test("reacquire across the rollover", async () => {
  const cs = new CompositeSemaphore(["a"]);
  for (let i = 0; i < 250; i++) {
    const p = cs.acquire("r");
    await until(() => cs.waiting("r"));
    await cs.release("a", i);
    eq(await p, i);
  }
});

test("a round releases exactly the rights waiting at the cut", async () => {
  const cs = new CompositeSemaphore(["a"]);
  for (let round = 0; round < 100; round++) {
    const ps = Array.from({ length: 20 }, (_, i) => cs.acquire(`r${i}`));
    await until(() => Array.from({ length: 20 }, (_, i) => cs.waiting(`r${i}`)).every(Boolean));
    await cs.release("a", round);
    eq(await Promise.all(ps), Array(20).fill(round));
  }
});

test("status defaults to 1", async () => {
  const cs = new CompositeSemaphore(["a"]);
  const p = cs.acquire("r");
  await until(() => cs.waiting("r"));
  await cs.release("a");
  eq(await p, 1);
});

test("addLeft waits for the round in progress", async () => {
  const cs = new CompositeSemaphore(["a", "b"]);
  const first = cs.acquire("r");
  await until(() => cs.waiting("r"));
  await cs.release("a");
  let added = false;
  const adding = cs.addLeft("c").then(() => (added = true));
  await sleep(20);
  assert(!added, "added mid-round");
  await cs.release("b");
  await first; await adding;
  let done = false;
  const next = cs.acquire("r").then(() => (done = true));
  await until(() => cs.waiting("r"));
  await cs.release("a"); await cs.release("b");
  await sleep(20);
  assert(!done, "c is now a left");
  await cs.release("c");
  await next;
});

test("a waiting right cannot acquire twice", async () => {
  const cs = new CompositeSemaphore(["a"]);
  const first = cs.acquire("r");
  await until(() => cs.waiting("r"));
  let err;
  await cs.acquire("r").catch((e) => (err = e));
  assert(err instanceof RightWaitingError);
  await cs.release("a");
  await first;
});

// -- CS gate under forced timing ---------------------------------------------

test("the gate waits for a CSWait slow to reach its semaphore (7b)", () => {
  const log = [];
  return withCS({ Ok: rec(log) }, async (d) => {
    Handoff.hook = async (site) => { if (site === "semaphore.acquire") await sleep(150); };
    d.enqueue(item("CSWait", "a", "w1", "Ok", 1), item("CSRelease", "a", 0, 0));
    await until(() => log.includes("f:1"));
  });
});

test("a late joiner keeps the registration (6)", () => {
  const log = [];
  return withCS({ Ok: rec(log) }, async (d) => {
    let first = true;
    Handoff.hook = async (site) => {
      if (site === "cswait.cleanup" && first) { first = false; await sleep(300); }
    };
    d.enqueue(item("CSWait", "a", "w1", "Ok", 1));
    await until(() => d.semaphore("a")?.waiting("w1") === true);
    d.enqueue(item("CSRelease", "a", 0, 0)); // w1 released; its cleanup is slow
    await until(() => d.semaphore("a")?.waiting("w1") === false);
    d.enqueue(item("CSWait", "a", "w2", "Ok", 2)); // joins the same semaphore
    await until(() => d.semaphore("a")?.waiting("w2") === true);
    await until(() => log.includes("f:1")); // w1's cleanup has run
    d.enqueue(item("CSRelease", "a", 0, 0));
    await until(() => log.includes("f:2"));
  });
});

test("gate signals are not lost (7a)", () => {
  const log = [];
  return withCS({ Ok: rec(log) }, async (d) => {
    Handoff.hook = async (site) => { if (site === "gate.wait") await sleep(50); };
    for (let i = 0; i < 20; i++) d.enqueue(item("CSWait", `k${i}`, `w${i}`, "Ok", i));
    await until(() => d.liveEvents === 20);
    for (let i = 0; i < 20; i++) d.enqueue(item("CSRelease", `k${i}`, 0, 0));
    await until(() => Array.from({ length: 20 }, (_, i) => log.includes(`f:${i}`)).every(Boolean));
  });
});

test("clear releases waits without their pending items", () => {
  const log = [];
  return withCS({ Ok: rec(log) }, async (d, bb) => {
    d.enqueue(item("CSWait", "a", "w1", "Ok", 1));
    await until(() => d.semaphore("a")?.waiting("w1") === true);
    d.clearCsWaits(bb);
    await until(() => d.liveEvents === 0 && d.semaphore("a") === undefined);
    await sleep(30);
    eq(log, []);
  });
});

test("the CS state lives on the blackboard's volatile key", () => withCS({}, async (_d, bb) => {
  assert(bb.volatile !== undefined && bb.CSWait !== undefined && bb.CSRelease !== undefined);
}));

// -- sim ---------------------------------------------------------------------

function simFx(log) {
  return class extends SimEvent {
    dispatch(_ed, _tag, duration) { return duration; }
    finish(ed, tag, _duration, ...next) { log.push([tag, ed.now]); ed.enqueue(...next); }
  };
}

async function withSim(cls, events, body) {
  const bb = { ...events };
  const d = new cls(bb, "s");
  d.logger = Loggers.discard;
  d.start();
  try { await body(d, bb); } finally { Handoff.hook = null; d.stop(); await d.join(); }
}

// Nothing queued, scheduled or live, held for 20 polls in a row: between
// taking an item off the queue and scheduling it, all three read zero for
// a moment, so one reading is not enough.
const quiet = (d) => {
  let stable = 0;
  return until(() => {
    stable = d.queueLength === 0 && d.scheduledEvents === 0 && d.liveEvents === 0 ? stable + 1 : 0;
    return stable >= 20;
  });
};

test("a sim run is deterministic, whatever the timing", async () => {
  const runs = [];
  for (let k = 0; k < 3; k++) {
    const log = [];
    await withSim(SimClockCSBQCVED, { S: simFx(log) }, async (d) => {
      if (k > 0) Handoff.hook = async () => { if (Math.random() < 0.3) await sleep(1); };
      d.enqueue(item("S", "a", 3, ["S", "c", 1]), item("S", "b", 2, ["S", "d", 2]), item("S", "e", 4));
      await quiet(d);
    });
    runs.push(log);
  }
  eq(runs[0], [["b", 2], ["a", 3], ["e", 4], ["d", 4], ["c", 4]]); // ties fire in quote order
  eq(runs[1], runs[0]); eq(runs[2], runs[0]);
});

test("sim: a CSRelease in the CSWait's batch waits for it (the gate verdict)", () => {
  const log = [];
  return withSim(SimClockCSBQCVED, { S: simFx(log) }, async (d) => {
    Handoff.hook = async (site) => { if (site === "semaphore.acquire") await sleep(100); };
    d.enqueue(item("CSWait", "k", "r1", "S", "x", 1), item("CSRelease", "k", 0, 0));
    await until(() => log.length === 1);
    eq(log, [["x", 1]]);
  });
});

test("a quote that is not a duration is refused", () => {
  const log = [];
  class NoQuote extends SimEvent { dispatch() { return "soon"; } finish() { log.push("finished"); } }
  return withSim(SimClockCSBQCVED, { NoQuote, S: simFx(log) }, async (d) => {
    d.enqueue(item("NoQuote", 1), item("S", "b", 1));
    await quiet(d);
    eq(log, [["b", 1]]);
  });
});

test("a stale cancel never hits a later event with the same id", () => {
  const log = [];
  return withSim(SimClockCSBQCVED, { S: simFx(log) }, async (d) => {
    d.enqueue(item("S", "a", 1));
    await quiet(d);
    eq(d.cancel(0), false); // already fired
    eq(d.cancel(12345), false); // never used
    d.enqueue(item("S", "b", 1));
    await quiet(d);
    eq(log, [["a", 1], ["b", 2]]);
  });
});

test("stepWorld sees each interval, and an engine is attached", async () => {
  const steps = [];
  class Engine extends SimClockCSBQCVED { stepWorld(from, to) { steps.push([from, to]); } }
  assert(!new SimClockCSBQCVED({}, "p").engineAttached);
  const log = [];
  await withSim(Engine, { S: simFx(log) }, async (d) => {
    assert(d.engineAttached);
    d.enqueue(item("S", "a", 2, ["S", "b", 3]));
    await quiet(d);
  });
  eq(steps, [[0, 2], [2, 5]]);
});

test("a long sim run yields to the host", () => {
  let n = 0;
  class Loop extends SimEvent { dispatch() { return 1; } finish(ed) { if (++n < 2000) ed.enqueue(item("Loop", 1)); } }
  return withSim(SimClockCSBQCVED, { Loop }, async (d) => {
    let ticks = 0;
    const timer = setInterval(() => ticks++, 0);
    d.enqueue(item("Loop", 1));
    await until(() => n === 2000, 10000);
    clearInterval(timer);
    assert(ticks > 0, "timers never ran during the run");
  });
});

// -- recording ---------------------------------------------------------------

class Quick extends RecordingEvent {
  dispatch(_ed, duration) { return duration; }
  runOutcome(_ed, _duration, actual) { if (actual !== undefined) this.actualDuration = actual; return "DONE"; }
}

test("take waits for a record, then drains everything", () => withSim(SimClockRecordingDispatch, { Q: Quick }, async (d, bb) => {
  assert(bb.recordings === d.recordings, "the log is on the blackboard");
  const taken = d.recordings.take();
  d.enqueue(item("Q", 1), item("Q", 2));
  const first = await taken;
  assert(first.length >= 1);
  await quiet(d);
  const rest = d.recordings.pending > 0 ? await d.recordings.take() : [];
  eq(first.length + rest.length, 2);
  eq(d.recordings.pending, 0);
  eq(first[0].event, "Quick");
}));

test("settling is refused with an engine attached", async () => {
  const errors = [];
  class Engine extends SimClockRecordingDispatch { stepWorld() {} }
  const bb = { Q: Quick };
  const d = new Engine(bb, "s");
  d.logger = (level, msg) => { if (level === "error") errors.push(msg); };
  d.start();
  d.enqueue(item("Q", 4, 1));
  await quiet(d);
  d.stop(); await d.join();
  eq(d.now, 4);
  assert(errors.some((m) => m.includes("cannot settle")), "no settle error");
  eq(d.recordings.snapshot()[0].actual_duration, 1);
});

test("settling moves the clock back to started_at + actual_duration", () => {
  const log = [];
  return withSim(SimClockRecordingDispatch, { Q: Quick, S: simFx(log) }, async (d) => {
    d.enqueue(item("Q", 4, 1));
    await quiet(d);
    eq(d.recordings.snapshot()[0].t, 4);
    eq(d.now, 1);
    d.enqueue(item("S", "next", 1)); // quoted at the settled clock
    await quiet(d);
    eq(log, [["next", 2]]);
  });
});

test("a recording event on a plain dispatch runs its outcome", () => {
  const seen = [];
  class Plain extends RecordingEvent { runOutcome(_e, ...a) { seen.push(a.length); return "X"; } }
  return withQueue({ P: Plain }, async (d) => {
    d.enqueue(item("P"));
    await until(() => seen.length === 1);
  });
});

test("wall clock: a cancel after the event returned writes no PREEMPTED record", () => {
  class Fast extends RecordingEvent { runOutcome() { return "OK"; } }
  return withSim(WallClockRecordingDispatch, { F: Fast }, async (d) => {
    d.enqueue(item("F"));
    await until(() => d.recordings.pending === 1);
    eq(d.cancel(0), false);
    const [r] = d.recordings.snapshot();
    eq(r.outcome, "OK");
    assert(r.t >= r.started_at);
  });
});

test("wall clock: the preempt signal aborts", () => {
  class Slow extends RecordingEvent {
    async runOutcome() {
      await new Promise((r) => this.preemptSignal.addEventListener("abort", r, { once: true }));
      return this.preemptRequested() ? "STOPPED" : "?";
    }
  }
  return withSim(WallClockRecordingDispatch, { S: Slow }, async (d) => {
    d.enqueue(item("S"));
    await until(() => d.runningRecordings.length === 1);
    eq(d.cancel(0), true);
    await until(() => d.recordings.pending === 1);
    const [r] = d.recordings.snapshot();
    eq([r.outcome, r.partial_outcome], ["PREEMPTED", "STOPPED"]);
  });
});

// -- the README example ------------------------------------------------------

test("README example", async () => {
  const out = [];
  let done;
  const finished = new Promise((r) => (done = r));

  class Greet extends CommonEvent {
    dispatch(_ed, who) { out.push(`hello, ${who}`); }
    finish(ed, who) { ed.enqueue(item("Bye", who)); }
  }
  class Bye extends CommonEvent {
    dispatch() {}
    finish(_ed, who) { out.push(`bye, ${who}`); done(); }
  }

  const blackboard = { Greet, Bye }; // the blackboard is the registry
  const d = new CSBQCVED(blackboard, "main");
  d.start();
  // waits for a round of "a" and "b", then runs Greet
  d.enqueue(item("CSWait", "a,b", "main", "Greet", "world"));
  d.enqueue(item("CSRelease", "a,b", 0, 0));
  await finished;
  d.stop();
  await d.join();
  eq(out, ["hello, world", "bye, world"]);
});

// -- run ---------------------------------------------------------------------

/** Runs the tests (those whose name contains `only`); returns the failure count. */
export async function runUnitTests(only = "", log = console.log) {
  let failed = 0, ran = 0;
  for (const t of tests) {
    if (only && !t.name.includes(only)) continue;
    ran++;
    Handoff.hook = null;
    try {
      await t.fn();
      log(`ok    ${t.name}`);
    } catch (e) {
      failed++;
      log(`FAIL  ${t.name}\n      ${String(e?.stack ?? e).split("\n").slice(0, 4).join("\n      ")}`);
    }
  }
  return { ran, failed };
}

const cli = globalThis.Deno ? { args: Deno.args, exit: Deno.exit } : globalThis.process?.argv
  ? { args: process.argv.slice(2), exit: process.exit } : null;
if (cli && import.meta.url.endsWith("/test/unit.mjs")) {
  const { ran, failed } = await runUnitTests(cli.args[0]);
  const runtime = globalThis.Deno ? `deno ${Deno.version.deno}` : globalThis.Bun ? `bun ${Bun.version}` : `node ${process.version}`;
  console.log(`\n${runtime}: ${ran - failed} passed, ${failed} failed`);
  cli.exit(failed > 0 ? 1 : 0);
}
