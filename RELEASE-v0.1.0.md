# @its2pawan/queue-kit v0.1.0 — Release Notes

First public release of **@its2pawan/queue-kit**: a zero-dependency, in-memory job queue for Node.js >= 18. Ships ESM + CJS + TypeScript types.

## Features

- Priority queue (higher runs first, FIFO within equal priority) with a configurable concurrency limit (`setConcurrency()` at runtime).
- Delay and scheduling per job: `delay` or `runAt` (Date / timestamp).
- Retries with exponential backoff + jitter (`retryDelay`, `backoffFactor`, `maxRetryDelay`), per job or queue-wide.
- Per-job timeouts with an abort `signal` in the handler context (`{ id, attempt, signal, data }`).
- `queue.add()` / `queue.enqueue()` returns a promise for the result (with an `.id`); ignoring it will not crash the process with an unhandled rejection.
- Pause/resume, cancel pending jobs (`cancel(id)`, `clear()`), `drain()` / `onIdle()`, and graceful `shutdown()` with optional timeout.
- Events (`added`, `started`, `completed`, `retrying`, `failed`, `deadLetter`, `cancelled`, `paused`, `resumed`, `idle`, `shutdown`), `stats()` counters, and a dead-letter list via `queue.deadLetter()`.
- Exported errors: `TimeoutError`, `CancelledError`, `ShutdownError`.

## Install

Registry (npm — use once v0.1.0 is published there):

```bash
npm install @its2pawan/queue-kit@0.1.0
```

Direct from Git (works before / without an npm release):

```bash
npm install github:Its2Pawan/queue-kit#v0.1.0
# or, from a local clone:
git clone https://github.com/Its2Pawan/queue-kit.git
cd queue-kit
npm test
```

## Honest limits

- **In-memory, single process only.** Jobs are not persisted and are lost when the process restarts or crashes. It is not Redis-backed and does not share work across processes or machines.
- No dashboard, no cron syntax, no job persistence. For durable, distributed jobs, use a Redis/DB-backed queue instead.
- JavaScript cannot force-stop a running handler: on timeout the attempt is abandoned and `signal` aborts — handlers must cooperate and stop.
- This is a first `0.1.0` release; the API may still change before `1.0.0`.

## Author

Built by **Pawan Kumar (Its2Pawan)**.

- GitHub: https://github.com/Its2Pawan
- HQ: https://its2pawan.github.io/its2pawan-hq/
- Portfolio: https://its2pawan.us.ci
- Sponsor: https://github.com/sponsors/ALLAY-XD-20

## License

MIT — see `LICENSE` in the repository.
