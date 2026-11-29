/**
 * eventdispatch: work runs as Events, each constructed from a
 * serialized queue item, dispatched in its own task, and finished —
 * and only an event's finish decides what is dispatched next.
 *
 * eventdispatch spec v0.3: base, sim, recording.
 */
export {
  Blackboard, Deserializers, Env, Handoff, item, Loggers, Registry, SPEC_VERSION,
  type Deserializer, type Event, type Item, type Level, type Logger,
} from "./event.js";
export { Dispatcher, MAX_EVENT_ID, type DispatcherOptions } from "./dispatcher.js";
export { CompositeSemaphore, RightWaitingError, ROLLOVER } from "./semaphore.js";
export { CLEARED_STATUS, CSRelease, CSWait, parseLefts } from "./cs.js";
export { SimDispatcher, type Scheduled, type SimDispatcherOptions } from "./sim.js";
export {
  PREEMPTED, RECORDINGS_KEY, RecordingEvent, RecordingLog, SimRecordingDispatcher, WallRecordingDispatcher,
  type Record,
} from "./recording.js";
