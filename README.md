# @pontlabsai/eventdispatch (TypeScript)

TypeScript implementation of [eventdispatch](https://github.com/pontlabsai/eventdispatch-spec):
work runs as **Events**, each constructed from a serialized queue item,
dispatched in its own task, and finished — and only an event's
`finish` decides what is dispatched next.

**eventdispatch spec v0.3: base, sim, recording.** Package versions
0.3.x implement spec 0.3.

Runs in browsers, Node.js (20+), Deno and Bun: web-standard APIs only,
no dependencies. Everything runs on one thread, as async tasks.

## Install

1. **Package:** [`@pontlabsai/eventdispatch` on npm](https://www.npmjs.com/package/@pontlabsai/eventdispatch) (browsers, Node.js 20+, Deno, Bun).
2. **Install:** `npm install @pontlabsai/eventdispatch` (Bun: `bun add @pontlabsai/eventdispatch`; Deno: `deno add npm:@pontlabsai/eventdispatch`).
3. **Use:** `import { Dispatcher, item } from "@pontlabsai/eventdispatch";`.
4. **Other languages:** [Python](https://github.com/pontlabsai/python-eventdispatch) · [ROS 2](https://github.com/pontlabsai/ros2_eventdispatch) · [Go](https://github.com/pontlabsai/go-eventdispatch) · [Kotlin](https://github.com/pontlabsai/kotlin-eventdispatch); all follow the [spec](https://github.com/pontlabsai/eventdispatch-spec).

## Example

```ts
import { Dispatcher, item, type Env } from "@pontlabsai/eventdispatch";

const d = new Dispatcher("main", { cs: true });

// Greet prints, then hands off to the next event.
d.register("Greet", () => ({
  dispatch(_env: Env, [who]: unknown[]) { console.log("hello,", who); },
  finish(env: Env, [who]: unknown[]) { env.enqueue(item("Bye", who)); },
}));
d.register("Bye", () => ({
  dispatch() {},
  finish(_env: Env, [who]: unknown[]) { console.log("bye,", who); d.stop(); },
}));
d.start();

// waits for a round of "a" and "b", then runs Greet
d.enqueue(item("CSWait", "a,b", "main", "Greet", "world"));
d.enqueue(item("CSRelease", "a,b", 0, 0));
await d.join();
```

## Concepts

1. **Item**: `[name, arg1, ...]`, as decoded from JSON; `item(name, ...args)` builds one.
2. **Event**: `dispatch(env, args)` does the work in its own task (it may be
   `async`); `finish(env, args)` runs when it returns and enqueues what is next.
   An error thrown in `dispatch` releases the event without `finish`;
   one in `finish` is logged and the dispatcher carries on.
3. **Dispatcher**: `new Dispatcher(name, options)`, `register`, `enqueue`,
   `start`, `stop`, `join`. Setting `switch = false` drops items until it is
   turned back on.
4. **CS** (`cs: true`): `CSWait` holds a pending item until every one of its
   lefts has been released by `CSRelease`; `clearCSWaits()` releases waits
   without their pending items.
5. **Clockless**: nothing in the base profile waits on a timer.

An event that awaits never blocks another. One that computes for a long
time without awaiting blocks the thread, as any JavaScript does: move that
work to a Worker and await its result.

## Sim clock

`SimDispatcher` runs events on a simulated clock that moves only when an
event completes. An event's `dispatch` returns a duration (synchronously);
its `finish` runs at completion time, in completion-time order, ties in
quote order, so a run is deterministic.

```ts
import { SimDispatcher, item, type Env } from "@pontlabsai/eventdispatch";

const sim = new SimDispatcher("sim");
sim.register("Move", () => ({
  dispatch: (_env: Env, [, duration]: unknown[]) => duration as number,
  finish: (env: Env, [name]: unknown[]) => console.log(name, "arrived at", sim.now),
}));
sim.start();
sim.enqueue(item("Move", "a", 3), item("Move", "b", 1)); // b arrived at 1, a arrived at 3
```

`cancel(eventId)` removes a scheduled completion. Pass `stepWorld(from, to)`
to step an engine's world before each completion.

## Recording

Subclass `RecordingEvent` (register it with `RecordingEvent.deserialize`):
`dispatch` returns the quote, `runOutcome` does the work and returns the
outcome, and `wake` marks records that need attention.
`SimRecordingDispatcher` and `WallRecordingDispatcher` write a record per
completion to `recordings`; `await recordings.take()` returns everything
buffered. On the wall clock, `cancel(eventId)` aborts the event's
`preemptSignal`, and its PREEMPTED record is written when it returns.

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
