# Changelog

## 0.3.3

Restructured into the trunk of spec 0.3.3, with the reference's class
names and inheritance. **Breaking:** the 0.3.2 API (`Dispatcher`,
`SimDispatcher`, `SimRecordingDispatcher`, `WallRecordingDispatcher`,
`register`, `Env`) is gone.

- Classes: `EventDispatch` → `BlackboardQueueCVED` → `CSBQCVED` →
  `SimClockCSBQCVED` → `SimClockRecordingDispatch`, and
  `WallClockRecordingDispatch` (extends `CSBQCVED`). Each level is
  exported and usable as a base to branch from.
- Events are classes: `Event` / `CommonEvent`, `SimEvent`,
  `RecordingEvent`, constructed as `new cls(eventId, blackboard)` from
  their static `deserialize(ed, blackboard, tokens)`; `dispatch(ed, ...args)`
  and `finish(ed, ...args)`.
- The blackboard (a plain object) is the registry and holds
  `<name>_queue`, `<name>_cv`, `<name>_hb`, `<name>_dispatch`, `volatile`
  and `recordings`.
- Overridable hooks: `dispatch`, `dispatchFinish`, `reserveEventId` /
  `releaseEventId`, `idle`, `priorCb`, `drain`, `doDispatch`, `postCb`,
  `afterDrain`, `stepWorld`, `cancel`.
- `run(blackboard)` is public; `start` / `stop` / `join` and `enqueue` are
  conveniences.
- Passes all 58 conformance scenarios of the claimed profiles (spec
  v0.3.3), including the trunk branches, under stress too.

## 0.3.2

- Renamed on npm to `@pontlabsai/eventdispatch` (GitHub org move); the
  old `@cyan-at/eventdispatch` name is superseded. Repository and
  homepage links now point at `pontlabsai/typescript-eventdispatch`.
  No code changes.

## 0.3.1

- Published on npm as `@cyan-at/eventdispatch`: npm refused the unscoped
  name as too similar to an existing package. No code changes; 0.3.0 was
  never published to npm.

## 0.3.0

First release. Implements eventdispatch spec 0.3: base (core, queue, cs),
sim and recording.

- One thread, async tasks; web-standard APIs only. Tested on Node.js 20, 22
  and 24, Deno 2, Bun 1 and Chrome.
- Passes all 52 conformance scenarios of the claimed profiles (spec v0.3.1),
  including under stress.
