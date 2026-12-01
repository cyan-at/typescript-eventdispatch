# @pontlabsai/eventdispatch (TypeScript)

TypeScript implementation of [eventdispatch](https://github.com/pontlabsai/eventdispatch-spec):
work runs as **Events**, each constructed from a serialized queue item,
dispatched in its own task, and finished — and only an event's
`finish` decides what is dispatched next.

**eventdispatch spec v0.3.3: base, sim, recording, on the trunk.**
Package versions 0.3.x implement spec 0.3. The classes, their names and
their inheritance match the reference,
[python-eventdispatch](https://github.com/pontlabsai/python-eventdispatch),
with camelCase methods.

Runs in browsers, Node.js (20+), Deno and Bun: web-standard APIs only,
no dependencies. Everything runs on one thread, as async tasks.

## Install

1. **Package:** [`@pontlabsai/eventdispatch` on npm](https://www.npmjs.com/package/@pontlabsai/eventdispatch) (browsers, Node.js 20+, Deno, Bun).
2. **Install:** `npm install @pontlabsai/eventdispatch` (Bun: `bun add @pontlabsai/eventdispatch`; Deno: `deno add npm:@pontlabsai/eventdispatch`).
3. **Use:** `import { CSBQCVED, CommonEvent, item } from "@pontlabsai/eventdispatch";`.
4. **Other languages:** [Python](https://github.com/pontlabsai/python-eventdispatch) · [ROS 2](https://github.com/pontlabsai/ros2_eventdispatch) · [Go](https://github.com/pontlabsai/go-eventdispatch) · [Kotlin](https://github.com/pontlabsai/kotlin-eventdispatch) · [Rust](https://github.com/pontlabsai/rust-eventdispatch); all follow the [spec](https://github.com/pontlabsai/eventdispatch-spec).

## Example

```ts
import { CommonEvent, CSBQCVED, EventDispatch, item } from "@pontlabsai/eventdispatch";

// Greet prints, then hands off to the next event.
class Greet extends CommonEvent {
  dispatch(_ed: EventDispatch, who: string) { console.log("hello,", who); }
  finish(ed: CSBQCVED, who: string) { ed.enqueue(item("Bye", who)); }
}
class Bye extends CommonEvent {
  dispatch() {}
  finish(ed: CSBQCVED, who: string) { console.log("bye,", who); ed.stop(); }
}

const blackboard = { Greet, Bye }; // the blackboard is the registry
const d = new CSBQCVED(blackboard, "main");
d.start();

// waits for a round of "a" and "b", then runs Greet
d.enqueue(item("CSWait", "a,b", "main", "Greet", "world"));
d.enqueue(item("CSRelease", "a,b", 0, 0));
await d.join();
```

## The trunk

Each class extends the one above it, and every level is usable on its
own and as a base to branch from (spec `trunk.md`):

| Class | Extends | Adds |
|---|---|---|
| `EventDispatch` | | `dispatch(event, ...args)` in its own task, then `finish`; the switch; pooled event ids |
| `BlackboardQueueCVED` | `EventDispatch` | `<name>_queue`, `<name>_cv`, `<name>_hb` on the blackboard; `run(blackboard)` drains the queue |
| `CSBQCVED` | `BlackboardQueueCVED` | `CSWait` / `CSRelease`: the composite-semaphore gate |
| `SimClockCSBQCVED` | `CSBQCVED` | a sim clock; `stepWorld`, `cancel`, `now` |
| `SimClockRecordingDispatch` | `SimClockCSBQCVED` | a record per completion, on the sim clock |
| `WallClockRecordingDispatch` | `CSBQCVED` | a record per completion, on the wall clock |

1. **Blackboard**: a plain object shared by every dispatch on it. It holds
   the event classes by name (`blackboard["Greet"] = Greet`), each
   dispatch (`<name>_dispatch`), its queue keys, the CS state
   (`volatile`) and `recordings`.
2. **Item**: `[name, arg1, ...]`, as decoded from JSON; `item(name, ...args)`
   builds one. The class's static `deserialize(ed, blackboard, tokens)`
   turns the tokens into constructor and dispatch arguments.
3. **Event**: `new cls(eventId, blackboard)`; `dispatch(ed, ...args)` does the
   work in its own task (it may be `async`); `finish(ed, ...args)` runs when
   it returns and enqueues what is next. An error thrown in `dispatch`
   releases the event without `finish`; one in `finish` is logged and the
   dispatch carries on.
4. **Run**: `run(blackboard)` waits while `idle()`, then runs one cycle:
   `priorCb()` (returning `false` closes the gate), `drain()` → `doDispatch(item)`
   per item, `postCb()`, then `afterDrain(gateOpen)`. `start()`, `stop()`
   and `join()` run it as a task. `enqueue(...items)` appends and notifies.
5. **Switch**: `dispatchSwitch = false` refuses dispatches (items are dropped)
   until it is turned back on.
6. **CS**: `CSWait` holds a pending item until every one of its lefts has been
   released by `CSRelease`; `clearCsWaits(blackboard)` releases waits without
   their pending items.

### Branching

Subclass any level and override only the hooks you need; the rest keep
the level's behavior:

```ts
class Routed extends BlackboardQueueCVED {
  doDispatch(blackboard: Blackboard, it: Item) {
    if (it[0] === "Alias") it = ["Greet", ...it.slice(1)];
    return super.doDispatch(blackboard, it);
  }
}
```

An event that awaits never blocks another. One that computes for a long
time without awaiting blocks the thread, as any JavaScript does: move that
work to a Worker and await its result.

## Sim clock

`SimClockCSBQCVED` runs events on a simulated clock that moves only when an
event completes. A `SimEvent`'s `dispatch` returns a duration; its `finish`
runs at completion time, in completion-time order, ties in quote order, so
a run is deterministic.

```ts
class Move extends SimEvent {
  dispatch(_ed: EventDispatch, _name: string, duration: number) { return duration; }
  finish(ed: SimClockCSBQCVED, name: string) { console.log(name, "arrived at", ed.now); }
}
const sim = new SimClockCSBQCVED({ Move }, "sim");
sim.start();
sim.enqueue(item("Move", "a", 3), item("Move", "b", 1)); // b arrived at 1, a arrived at 3
```

`cancel(eventId)` removes a scheduled completion. Override
`stepWorld(from, to)` to step an engine's world before each completion
(`engineAttached` is then true).

## Recording

Subclass `RecordingEvent`: `dispatch` returns the quote, `runOutcome` does
the work and returns the outcome, and `wake` marks records that need
attention. `SimClockRecordingDispatch` and `WallClockRecordingDispatch`
write a record per completion to `blackboard.recordings`;
`await recordings.take()` returns everything buffered. On the wall clock,
`cancel(eventId)` aborts the event's `preemptSignal`, and its PREEMPTED
record is written when it returns.

## Tests

The spec is a git submodule at `spec/`:

```bash
git submodule update --init
npm install
npm test                                            # build, types, unit + conformance on Node
node test/conformance.mjs --stress 10 --seed 1      # random delays at every hand-off
deno run -A test/unit.mjs && deno run -A test/conformance.mjs
bun test/unit.mjs && bun test/conformance.mjs
node test/browser.mjs                               # both suites in Chrome (Playwright)
```

`Handoff.hook` is the seam the stress mode uses: it is awaited wherever
work moves between tasks, and random delays there must never change an
outcome.

## License

Apache-2.0
