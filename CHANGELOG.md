# Changelog

## 0.3.2

- Repository and homepage links now point at
  `pontlabsai/typescript-eventdispatch` (GitHub org move). The package
  stays published as `@cyan-at/eventdispatch`. No code changes.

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
