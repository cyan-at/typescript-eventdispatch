# Changelog

## 0.3.0

First release. Implements eventdispatch spec 0.3: base (core, queue, cs),
sim and recording.

- One thread, async tasks; web-standard APIs only. Tested on Node.js 20, 22
  and 24, Deno 2, Bun 1 and Chrome.
- Passes all 52 conformance scenarios of the claimed profiles (spec v0.3.1),
  including under stress.
