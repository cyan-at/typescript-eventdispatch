// Unit tests. Plain JavaScript over dist/, so the same file runs on
// Node (node test/unit.mjs), Deno (deno run -A ...) and Bun (bun ...).
import {
  CompositeSemaphore, Deserializers, Dispatcher, Handoff, item, Loggers, MAX_EVENT_ID, RecordingEvent,
  RightWaitingError, SimDispatcher, SimRecordingDispatcher, WallRecordingDispatcher,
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

function rec(log, { onDispatch, onFinish } = {}) {
  return () => ({
    async dispatch(env, a) { log.push(`d:${a[0]}`); await onDispatch?.(env, a); },
    async finish(env, a) { log.push(`f:${a[0]}`); await onFinish?.(env, a); },
  });
}

async function withDispatcher(opts, body) {
  const d = new Dispatcher("t", { logger: Loggers.discard, ...opts });
  d.start();
  try { await body(d); } finally {
    Handoff.hook = null;
    d.clearCSWaits();
    d.stop();
    await d.join();
  }
}

// -- queue -------------------------------------------------------------

test("finish enqueues the next event", () => withDispatcher({}, async (d) => {
  const log = [];
  d.register("A", rec(log, { onFinish: (env) => env.enqueue(item("B", 2)) }));
  d.register("B", rec(log));
  d.enqueue(item("A", 1));
  await until(() => log.includes("f:2"));
  eq(log, ["d:1", "f:1", "d:2", "f:2"]);
}));

test("dispatch never runs inside the drain", () => withDispatcher({}, async (d) => {
  // the whole batch is dispatched before any event's code runs, so an
  // event turning the switch off cannot drop the rest of its own batch
  const log = [];
  d.register("Off", rec(log, { onDispatch: (env) => { env.dispatcher.switch = false; } }));
  d.register("Ok", rec(log));
  d.enqueue(item("Off", 1), item("Ok", 2));
  await until(() => log.includes("f:2"));
}));

test("a dispatch error skips finish and releases the event", () => withDispatcher({}, async (d) => {
  const log = [];
  d.register("Bad", rec(log, { onDispatch: () => { throw new Error("boom"); } }));
  d.register("Ok", rec(log));
  d.enqueue(item("Bad", 1), item("Ok", 2));
  await until(() => log.includes("f:2") && d.liveEvents === 0);
  assert(!log.includes("f:1"));
}));

test("a synchronous throw in dispatch is caught too", () => withDispatcher({}, async (d) => {
  const log = [];
  d.register("Bad", () => ({ dispatch() { throw new Error("sync boom"); }, finish() { log.push("f"); } }));
  d.register("Ok", rec(log));
  d.enqueue(item("Bad", 1), item("Ok", 2));
  await until(() => log.includes("f:2") && d.liveEvents === 0);
  assert(!log.includes("f"));
}));

test("a finish error is logged and the dispatcher carries on", () => withDispatcher({}, async (d) => {
  const log = [];
  d.register("Bad", rec(log, { onFinish: () => { throw new Error("boom"); } }));
  d.register("Ok", rec(log));
  d.enqueue(item("Bad", 1));
  await until(() => d.liveEvents === 0 && log.includes("f:1"));
  d.enqueue(item("Ok", 2));
  await until(() => log.includes("f:2"));
}));

test("unknown, empty and argument-less items are dropped", () => withDispatcher({}, async (d) => {
  const log = [];
  d.register("Ok", rec(log));
  d.enqueue(item("Nope", 1), [], [42], item("Ok"), item("Ok", 3));
  await until(() => log.includes("f:3"));
  eq(log, ["d:3", "f:3"]);
}));

test("the switch drops items while off", () => withDispatcher({}, async (d) => {
  const log = [];
  d.register("Ok", rec(log));
  d.switch = false;
  d.enqueue(item("Ok", 1));
  await sleep(50);
  eq(log, []);
  d.switch = true;
  d.enqueue(item("Ok", 2));
  await until(() => log.includes("f:2"));
  assert(!log.includes("d:1"));
}));

test("event ids wrap at 30000", () => withDispatcher({}, async (d) => {
  const ids = [];
  d.register("Id", () => ({ dispatch() {}, finish(env) { ids.push(env.id); } }), Deserializers.anyArguments);
  d.enqueueAll(Array.from({ length: MAX_EVENT_ID + 2 }, () => item("Id")));
  await until(() => ids.length === MAX_EVENT_ID + 2, 20000);
  eq(new Set(ids).size, MAX_EVENT_ID);
  eq(ids.filter((i) => i < 2).length, 4);
}));

test("the dispatcher registers itself on the blackboard", () => withDispatcher({}, async (d) => {
  assert(d.blackboard.get("t_dispatch") === d);
}));

test("stop ends the loop", async () => {
  const d = new Dispatcher("t", { logger: Loggers.discard });
  d.start();
  d.stop();
  await Promise.race([d.join(), sleep(1000).then(() => { throw new Error("did not stop"); })]);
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

test("the gate waits for a CSWait slow to reach its semaphore (7b)", () => withDispatcher({ cs: true }, async (d) => {
  const log = [];
  d.register("Ok", rec(log));
  Handoff.hook = async (site) => { if (site === "semaphore.acquire") await sleep(150); };
  d.enqueue(item("CSWait", "a", "w1", "Ok", 1), item("CSRelease", "a", 0, 0));
  await until(() => log.includes("f:1"));
}));

test("a late joiner keeps the registration (6)", () => withDispatcher({ cs: true }, async (d) => {
  const log = [];
  d.register("Ok", rec(log));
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
}));

test("gate signals are not lost (7a)", () => withDispatcher({ cs: true }, async (d) => {
  const log = [];
  d.register("Ok", rec(log));
  Handoff.hook = async (site) => { if (site === "gate.wait") await sleep(50); };
  for (let i = 0; i < 20; i++) d.enqueue(item("CSWait", `k${i}`, `w${i}`, "Ok", i));
  await until(() => d.liveEvents === 20);
  for (let i = 0; i < 20; i++) d.enqueue(item("CSRelease", `k${i}`, 0, 0));
  await until(() => Array.from({ length: 20 }, (_, i) => log.includes(`f:${i}`)).every(Boolean));
}));

test("clear releases waits without their pending items", () => withDispatcher({ cs: true }, async (d) => {
  const log = [];
  d.register("Ok", rec(log));
  d.enqueue(item("CSWait", "a", "w1", "Ok", 1));
  await until(() => d.semaphore("a")?.waiting("w1") === true);
  d.clearCSWaits();
  await until(() => d.liveEvents === 0 && d.semaphore("a") === undefined);
  await sleep(30);
  eq(log, []);
}));

// -- sim ---------------------------------------------------------------------

function simFx(log) {
  return () => ({
    dispatch(_env, a) { return a[1]; },
    finish(env, a) { log.push([a[0], env.dispatcher.now]); env.enqueue(...a.slice(2)); },
  });
}

async function withSim(opts, body) {
  const d = new (opts.recording ? SimRecordingDispatcher : SimDispatcher)("s", { logger: Loggers.discard, ...opts });
  d.start();
  try { await body(d); } finally { d.stop(); await d.join(); }
}

const quiet = (d) => until(() => d.queueLength === 0 && d.scheduledEvents === 0 && d.liveEvents === 0);

test("a sim run is deterministic, whatever the timing", async () => {
  const runs = [];
  for (let k = 0; k < 3; k++) {
    const log = [];
    await withSim({}, async (d) => {
      d.register("S", simFx(log));
      if (k > 0) Handoff.hook = async () => { if (Math.random() < 0.3) await sleep(1); };
      d.enqueue(item("S", "a", 3, ["S", "c", 1]), item("S", "b", 2, ["S", "d", 2]), item("S", "e", 4));
      await quiet(d);
      Handoff.hook = null;
    });
    runs.push(log);
  }
  eq(runs[0], [["b", 2], ["a", 3], ["e", 4], ["d", 4], ["c", 4]]); // ties fire in quote order
  eq(runs[1], runs[0]); eq(runs[2], runs[0]);
});

test("sim: a CSRelease in the CSWait's batch waits for it (the gate verdict)", () => withSim({}, async (d) => {
  const log = [];
  d.register("S", simFx(log));
  Handoff.hook = async (site) => { if (site === "semaphore.acquire") await sleep(100); };
  d.enqueue(item("CSWait", "k", "r1", "S", "x", 1), item("CSRelease", "k", 0, 0));
  await until(() => log.length === 1);
  Handoff.hook = null;
  eq(log, [["x", 1]]);
}));

test("a promise is not a quote", () => withSim({}, async (d) => {
  const log = [];
  d.register("Async", () => ({ async dispatch() { return 1; }, finish() { log.push("finished"); } }));
  d.register("S", simFx(log));
  d.enqueue(item("Async", 1), item("S", "b", 1));
  await quiet(d);
  eq(log, [["b", 1]]);
}));

test("a stale cancel never hits a later event with the same id", () => withSim({}, async (d) => {
  const log = [];
  d.register("S", simFx(log));
  d.enqueue(item("S", "a", 1));
  await quiet(d);
  eq(d.cancel(0), false); // already fired
  eq(d.cancel(12345), false); // never used
  d.enqueue(item("S", "b", 1));
  await quiet(d);
  eq(log, [["a", 1], ["b", 2]]);
}));

test("stepWorld sees each interval, and an engine is attached", async () => {
  const steps = [];
  const d = new SimDispatcher("s", { logger: Loggers.discard, stepWorld: (from, to) => { steps.push([from, to]); } });
  assert(d.engineAttached);
  assert(!new SimDispatcher("p").engineAttached);
  const log = [];
  d.register("S", simFx(log));
  d.start();
  d.enqueue(item("S", "a", 2, ["S", "b", 3]));
  await quiet(d);
  d.stop(); await d.join();
  eq(steps, [[0, 2], [2, 5]]);
});

test("a long sim run yields to the host", () => withSim({}, async (d) => {
  let n = 0;
  d.register("Loop", () => ({ dispatch() { return 1; }, finish(env) { if (++n < 2000) env.enqueue(item("Loop", 1)); } }));
  let ticks = 0;
  const timer = setInterval(() => ticks++, 0);
  d.enqueue(item("Loop", 1));
  await until(() => n === 2000, 10000);
  clearInterval(timer);
  assert(ticks > 0, "timers never ran during the run");
}));

// -- recording ---------------------------------------------------------------

class Quick extends RecordingEvent {
  dispatch(_env, a) { return a[0]; }
  runOutcome(_env, a) { if (a.length > 1) this.actualDuration = a[1]; return "DONE"; }
}

test("take waits for a record, then drains everything", () => withSim({ recording: true }, async (d) => {
  d.register("Q", () => new Quick(), RecordingEvent.deserialize);
  const taken = d.recordings.take();
  d.enqueue(item("Q", 1), item("Q", 2));
  const first = await taken;
  assert(first.length >= 1);
  await quiet(d);
  const rest = d.recordings.pending > 0 ? await d.recordings.take() : [];
  eq(first.length + rest.length, 2);
  eq(d.recordings.pending, 0);
}));

test("settling is refused with an engine attached", async () => {
  const errors = [];
  const d = new SimRecordingDispatcher("s", {
    stepWorld: () => {}, logger: (level, msg) => { if (level === "error") errors.push(msg); },
  });
  d.register("Q", () => new Quick(), RecordingEvent.deserialize);
  d.start();
  d.enqueue(item("Q", 4, 1));
  await quiet(d);
  d.stop(); await d.join();
  eq(d.now, 4);
  assert(errors.some((m) => m.includes("cannot settle")), "no settle error");
  eq(d.recordings.snapshot()[0].actual_duration, 1);
});

test("settling moves the clock back to started_at + actual_duration", () => withSim({ recording: true }, async (d) => {
  const log = [];
  d.register("Q", () => new Quick(), RecordingEvent.deserialize);
  d.register("S", simFx(log));
  d.enqueue(item("Q", 4, 1));
  await quiet(d);
  eq(d.recordings.snapshot()[0].t, 4);
  eq(d.now, 1);
  d.enqueue(item("S", "next", 1)); // quoted at the settled clock
  await quiet(d);
  eq(log, [["next", 2]]);
}));

test("a recording event on a plain dispatcher runs its outcome", () => withDispatcher({}, async (d) => {
  const seen = [];
  class Plain extends RecordingEvent { runOutcome(_e, a) { seen.push(a.length); return "X"; } }
  d.register("P", () => new Plain(), RecordingEvent.deserialize);
  d.enqueue(item("P"));
  await until(() => seen.length === 1);
}));

test("wall clock: a cancel after the event returned writes no PREEMPTED record", async () => {
  const d = new WallRecordingDispatcher("w", { logger: Loggers.discard });
  class Fast extends RecordingEvent { runOutcome() { return "OK"; } }
  d.register("F", () => new Fast(), RecordingEvent.deserialize);
  d.start();
  d.enqueue(item("F"));
  await until(() => d.recordings.pending === 1);
  eq(d.cancel(0), false);
  const [r] = d.recordings.snapshot();
  eq(r.outcome, "OK");
  assert(r.t >= r.started_at);
  d.stop(); await d.join();
});

test("wall clock: the preempt signal aborts", async () => {
  const d = new WallRecordingDispatcher("w", { logger: Loggers.discard });
  class Slow extends RecordingEvent {
    async runOutcome() {
      await new Promise((r) => this.preemptSignal.addEventListener("abort", r, { once: true }));
      return this.preemptRequested() ? "STOPPED" : "?";
    }
  }
  d.register("S", () => new Slow(), RecordingEvent.deserialize);
  d.start();
  d.enqueue(item("S"));
  await until(() => d.runningRecordings.length === 1);
  eq(d.cancel(0), true);
  await until(() => d.recordings.pending === 1);
  const [r] = d.recordings.snapshot();
  eq([r.outcome, r.partial_outcome], ["PREEMPTED", "STOPPED"]);
  d.stop(); await d.join();
});

// -- the README example ------------------------------------------------------

test("README example", async () => {
  const out = [];
  let done;
  const finished = new Promise((r) => (done = r));
  const d = new Dispatcher("main", { cs: true });
  d.register("Greet", () => ({
    dispatch(_env, [who]) { out.push(`hello, ${who}`); },
    finish(env, [who]) { env.enqueue(item("Bye", who)); },
  }));
  d.register("Bye", () => ({
    dispatch() {},
    finish(_env, [who]) { out.push(`bye, ${who}`); done(); },
  }));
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
