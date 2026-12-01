// Type-checks the published declarations the way a user's code sees them.
import {
  type Blackboard, CommonEvent, CSBQCVED, EventDispatch, item, RecordingEvent, type Record, SimClockCSBQCVED,
  SimClockRecordingDispatch, SimEvent, WallClockRecordingDispatch,
} from "@pontlabsai/eventdispatch";

class Greet extends CommonEvent {
  dispatch(_ed: EventDispatch, who: string): void {
    console.log("hello,", who);
  }
  finish(ed: EventDispatch, who: string): void {
    (ed as CSBQCVED).enqueue(item("Bye", who));
  }
}

class Step extends SimEvent {
  dispatch(_ed: EventDispatch, duration: number): number {
    return duration;
  }
  finish(): void {}
}

class Move extends RecordingEvent {
  override dispatch(_ed: EventDispatch, duration: number): number {
    return duration;
  }
  override async runOutcome(): Promise<string> {
    return "ARRIVED";
  }
}

// a branch: override only the hooks you need
class Gated extends CSBQCVED {
  override async priorCb(blackboard: Blackboard): Promise<unknown> {
    return blackboard["open"] === true ? super.priorCb(blackboard) : false;
  }
}

const blackboard: Blackboard = { Greet, Step, Move };
const d = new Gated(blackboard, "main");
d.start();
d.enqueue(item("CSWait", "a,b", "main", "Greet", "world"), item("CSRelease", "a,b", 0, 0));
d.semaphore("a")?.waiting("main");
d.clearCsWaits(blackboard);

class Engine extends SimClockRecordingDispatch {
  override stepWorld(from: number, to: number): void {
    void [from, to];
  }
}
const sim = new Engine(blackboard, "sim");
const now: number = sim.now;
const records: Promise<Record[]> = sim.recordings.take();
sim.cancel(0);
const engine: boolean = new SimClockCSBQCVED({}, "s").engineAttached;
const wall = new WallClockRecordingDispatch(blackboard, "w");
const t: number = wall.now;
void [now, records, engine, t];
