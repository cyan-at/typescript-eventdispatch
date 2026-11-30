// Type-checks the published declarations the way a user's code sees them.
import {
  Dispatcher, item, RecordingEvent, SimDispatcher, SimRecordingDispatcher, WallRecordingDispatcher,
  type Env, type Event, type Record,
} from "@pontlabsai/eventdispatch";

class Greet implements Event {
  dispatch(_env: Env, args: unknown[]): void {
    console.log("hello,", args[0]);
  }
  finish(env: Env, args: unknown[]): void {
    env.enqueue(item("Bye", args[0]));
  }
}

class Move extends RecordingEvent {
  override dispatch(_env: Env, args: unknown[]): number {
    return Number(args[0]);
  }
  override async runOutcome(): Promise<string> {
    return "ARRIVED";
  }
}

const d = new Dispatcher("main", { cs: true });
d.register("Greet", () => new Greet());
d.start();
d.enqueue(item("CSWait", "a,b", "main", "Greet", "world"), item("CSRelease", "a,b", 0, 0));
d.semaphore("a")?.waiting("main");
d.clearCSWaits();

const sim = new SimRecordingDispatcher("sim", { stepWorld: (from: number, to: number) => void [from, to] });
sim.register("Move", () => new Move(), RecordingEvent.deserialize);
const now: number = sim.now;
const records: Promise<Record[]> = sim.recordings.take();
sim.cancel(0);
const engine: boolean = new SimDispatcher("s").engineAttached;
const wall = new WallRecordingDispatcher("w");
const t: number = wall.now;
void [now, records, engine, t];
