# @its2pawan/queue-kit

[![npm version](https://img.shields.io/npm/v/@its2pawan/queue-kit.svg)](https://www.npmjs.com/package/@its2pawan/queue-kit)
[![Node.js](https://img.shields.io/badge/node-%3E%3D18-brightgreen.svg)](https://nodejs.org/)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](./LICENSE)
[![Zero dependencies](https://img.shields.io/badge/dependencies-0-success.svg)](#)
[![GitHub](https://img.shields.io/badge/GitHub-Its2Pawan-181717.svg?logo=github)](https://github.com/Its2Pawan)

A zero-dependency, **in-memory** job queue for Node.js (>= 18): priority,
delay/scheduling, a concurrency limit, retries with exponential backoff +
jitter, per-job timeouts, pause/resume, `drain()`/`onIdle()`, events, stats,
a dead-letter list, and graceful shutdown. Ships ESM + CJS + TypeScript types.

> **Honest limits — read this first.**
> This queue lives **in memory, inside one Node.js process**. Jobs are **not
> persisted** and are **lost when the process restarts** or crashes. It is
> **not Redis-backed**, does not share work across processes/machines, and has
> no dashboard, cron syntax, or job persistence. If you need durable,
> distributed jobs, use a Redis/DB-backed queue instead. If you need simple
> background work inside a single service (send emails, resize images, retry
> a webhook, throttle API calls) with zero infrastructure, this is for you.

## Install

Direct from GitHub (works right now, no registry publish needed):

```bash
npm install github:Its2Pawan/queue-kit
```

Pin a tag or commit for reproducible installs, e.g.
`npm install github:Its2Pawan/queue-kit#v0.1.0`.

From npm (after the first tagged release is published — see
[`docs/PUBLISHING.md`](./docs/PUBLISHING.md)):

```bash
npm install @its2pawan/queue-kit
```

From GitHub Packages (same name, `@its2pawan/queue-kit`): add an `.npmrc`
next to your `package.json` — GitHub Packages requires authentication even
for public packages, so use a GitHub personal access token with the
`read:packages` scope, supplied via an environment variable (never commit
the token):

```ini
@its2pawan:registry=https://npm.pkg.github.com
//npm.pkg.github.com/:_authToken=${NODE_AUTH_TOKEN}
```

```bash
NODE_AUTH_TOKEN=<your-github-token> npm install @its2pawan/queue-kit
```

No dependencies. Node.js >= 18.

## Quick start

```js
// CommonJS
const { JobQueue } = require('@its2pawan/queue-kit');
// ESM: import { JobQueue } from '@its2pawan/queue-kit';

const queue = new JobQueue({ concurrency: 2, retryDelay: 200 });

queue.on('completed', ({ id, result }) => console.log(id, '->', result));
queue.on('retrying', ({ id, delay }) => console.log(id, 'retrying in', delay, 'ms'));
queue.on('failed', ({ id, error }) => console.log(id, 'gave up:', error.message));

// Returns a promise for the result (with an .id property).
const result = await queue.add(
  async (data, { attempt, signal }) => {
    // data = { to: 'user@example.com' }, attempt starts at 1,
    // signal aborts if this attempt times out.
    return `email sent to ${data.to} (attempt ${attempt})`;
  },
  { data: { to: 'user@example.com' }, priority: 5, retries: 3, timeout: 5000 },
);

await queue.add(async () => 'later', { delay: 1000 });               // delayed
await queue.add(async () => 'scheduled', { runAt: Date.now() + 5000 }); // scheduled

await queue.drain();          // wait until pending + active = 0
console.log(queue.stats());   // counters snapshot
console.log(queue.deadLetter()); // jobs that exhausted all retries
await queue.shutdown();       // stop accepting jobs, finish what's queued
```

Runnable examples are in [`examples/`](./examples):
`node examples/basic.js` (concurrency + priority + retry + dead-letter) and
`node examples/esm.mjs`.

## API

### `new JobQueue(options?)`

| Option | Default | Meaning |
| --- | --- | --- |
| `concurrency` | `1` | Max jobs running at the same time |
| `maxRetries` | `0` | Default retries **after** the first attempt |
| `retryDelay` | `100` | Base backoff delay (ms) |
| `backoffFactor` | `2` | Exponential multiplier per retry |
| `maxRetryDelay` | `30000` | Cap for the backoff delay (ms) |
| `jitter` | `true` | Randomise backoff to 50%–100% of the computed delay |
| `timeout` | `0` | Default per-attempt timeout (ms); `0` = none |

Backoff for the retry after attempt *n* is
`min(maxRetryDelay, retryDelay * backoffFactor^(n-1))`, then jitter is applied.

### `queue.add(handler, options?)` → `Promise<result> & { id }`

`handler(data, context)` may be async. `context` is
`{ id, attempt, signal, data }` (`attempt` starts at 1; `signal` aborts on
timeout). Awaiting the returned promise throws the final error if the job
fails for good; ignoring the promise will not crash the process with an
unhandled rejection. Alias: `queue.enqueue(...)`.

| Job option | Default | Meaning |
| --- | --- | --- |
| `id` | auto (`job-1`, …) | Custom id; must be unique among pending/active jobs |
| `data` | `undefined` | Payload passed to the handler |
| `priority` | `0` | Higher runs first; FIFO within equal priority |
| `delay` | `0` | Milliseconds before the job becomes ready |
| `runAt` | — | `Date` or ms timestamp when the job becomes ready (overrides `delay`) |
| `retries` / `maxRetries` | queue default | Retries after the first attempt |
| `retryDelay` | queue default | Base backoff delay (ms) for this job |
| `timeout` | queue default | Per-attempt timeout (ms); `0` = none |

> Timeout note: JavaScript cannot force-stop a running function. On timeout
> the attempt is abandoned (and retried/dead-lettered) and `context.signal`
> is aborted — cooperative handlers should listen to the signal and stop.

### Other methods

| Method | Behaviour |
| --- | --- |
| `queue.pause()` / `queue.resume()` | Stop / restart starting new jobs (running jobs continue) |
| `queue.isPaused`, `queue.pendingCount`, `queue.activeCount` | Live getters |
| `queue.setConcurrency(n)` | Change the limit; raising it starts more jobs immediately |
| `queue.cancel(id)` | Cancel a **pending** job (promise rejects `CancelledError`); returns `boolean` |
| `queue.clear()` | Cancel all pending jobs; returns how many |
| `queue.drain()` / `queue.onIdle()` | Promise resolving when pending + active = 0 |
| `queue.stats()` | `{ pending, delayed, active, added, completed, failed, retried, cancelled, deadLetter, concurrency, paused, shuttingDown }` |
| `queue.deadLetter()` | Copy of the dead-letter list: `{ id, data, attempts, priority, addedAt, failedAt, error: { name, message, code } }` |
| `queue.shutdown({ timeout }?)` | Reject new jobs, un-pause, wait for queued work; after `timeout` ms, cancel still-pending jobs. Resolves with final stats |

Errors exported: `TimeoutError` (`code: 'JOB_TIMEOUT'`),
`CancelledError` (`'JOB_CANCELLED'`), `ShutdownError` (`'QUEUE_SHUTDOWN'`).

### Events

`JobQueue` extends `EventEmitter`.

| Event | Payload | When |
| --- | --- | --- |
| `added` | `{ id, priority }` | Job accepted |
| `started` | `{ id, attempt }` | An attempt begins |
| `completed` | `{ id, result, attempts }` | Job succeeded |
| `retrying` | `{ id, attempt, nextAttempt, delay, error }` | Attempt failed, retry scheduled |
| `failed` | `{ id, error, attempts }` | **Final** failure only (retries exhausted) |
| `deadLetter` | `{ id, error, attempts }` | Same moment as `failed`; job added to dead-letter list |
| `cancelled` | `{ id }` | Pending job cancelled/cleared |
| `paused` / `resumed` | `{}` | Pause state changed |
| `idle` | `{}` | Pending + active reached 0 |
| `shutdown` | `{ stats }` | Graceful shutdown finished |

## FAQ

**1. Do jobs survive a restart?**
No. The queue is in-memory only — pending, delayed, and running jobs are lost
when the process exits. There is no Redis or database behind it. Persist
important work yourself (e.g. store it in your DB and re-enqueue on boot), or
use a durable queue.

**2. Can I run this across multiple servers / worker processes?**
No. Each process has its own independent queue; there is no shared state or
coordination. It is designed for background work inside a single service.

**3. What does `retries: 3` mean exactly?**
Up to 4 attempts in total: the first attempt plus 3 retries, waiting
`retryDelay`, then `retryDelay * backoffFactor`, etc. (capped by
`maxRetryDelay`, with jitter) between attempts. After the last failure the job
is rejected, `failed`/`deadLetter` fire, and it appears in `queue.deadLetter()`.

**4. Why is my `drain()` never resolving?**
Usually the queue is paused with pending jobs (`drain()` waits for them), or a
job never settles (a handler awaiting something that never resolves — add a
`timeout`), or new jobs keep being added. Check `queue.stats()`.

## Development

```bash
npm test            # node --test (built-in test runner, no dev dependencies)
npm run example     # concurrency + retry demo
npm run example:esm # ESM demo
```

## Author & links

Built by **Pawan Kumar (Its2Pawan)**.

- GitHub: https://github.com/Its2Pawan
- Portfolio: https://its2pawan.us.ci
- Repository: https://github.com/Its2Pawan/queue-kit
- Issues: https://github.com/Its2Pawan/queue-kit/issues

## Sponsor

If this saved you time, you can support the work:

- SOL: `8S4q4L142kkvZAxokXBUxFqXzFrZWq2NTd69xVsJZ2RJ`
- USDT (BNB): `0x13240C3a8C1416aa7Ce7B41ab61CeF7B19cf06C9`
- LTC: `LgKc1NhBS6J7J8Eh8YQkLpcz2rMasWnbD3`

A GitHub star helps too.

## License

MIT © Pawan Kumar (Its2Pawan)
