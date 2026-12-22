'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { JobQueue, TimeoutError, CancelledError, ShutdownError } = require('../index.cjs');

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

test('basic job resolves with handler result and exposes id', async () => {
  const q = new JobQueue();
  const p = q.add(async () => 42);
  assert.equal(typeof p.id, 'string');
  assert.equal(await p, 42);
});

test('FIFO order within equal priority at concurrency 1', async () => {
  const q = new JobQueue({ concurrency: 1 });
  const order = [];
  await Promise.all([1, 2, 3].map((n) => q.add(async () => { order.push(n); })));
  assert.deepEqual(order, [1, 2, 3]);
});

test('higher priority runs before lower priority', async () => {
  const q = new JobQueue({ concurrency: 1 });
  q.pause();
  const order = [];
  const jobs = [
    q.add(async () => order.push('low'), { priority: 1 }),
    q.add(async () => order.push('high'), { priority: 10 }),
    q.add(async () => order.push('mid'), { priority: 5 }),
  ];
  q.resume();
  await Promise.all(jobs);
  assert.deepEqual(order, ['high', 'mid', 'low']);
});

test('concurrency limit is never exceeded', async () => {
  const q = new JobQueue({ concurrency: 2 });
  let active = 0; let maxActive = 0;
  await Promise.all(Array.from({ length: 6 }, () => q.add(async () => {
    active += 1; maxActive = Math.max(maxActive, active);
    await sleep(20);
    active -= 1;
  })));
  assert.equal(maxActive, 2);
});

test('delayed job does not run early', async () => {
  const q = new JobQueue();
  const start = Date.now();
  await q.add(async () => 'done', { delay: 60 });
  assert.ok(Date.now() - start >= 50, `ran too early: ${Date.now() - start}ms`);
});

test('runAt schedules a job for an absolute time', async () => {
  const q = new JobQueue();
  const start = Date.now();
  const result = await q.add(async () => 'scheduled', { runAt: new Date(start + 50) });
  assert.equal(result, 'scheduled');
  assert.ok(Date.now() - start >= 40);
});

test('retry succeeds after transient failures and emits retrying', async () => {
  const q = new JobQueue({ retryDelay: 5, jitter: false });
  let retries = 0;
  q.on('retrying', () => { retries += 1; });
  const result = await q.add(async (_d, { attempt }) => {
    if (attempt < 3) throw new Error('flaky');
    return 'ok';
  }, { retries: 5 });
  assert.equal(result, 'ok');
  assert.equal(retries, 2);
  assert.equal(q.stats().retried, 2);
  assert.equal(q.stats().completed, 1);
});

test('exhausted retries reject, emit failed once, and land in dead-letter', async () => {
  const q = new JobQueue({ retryDelay: 5, jitter: false });
  let failed = 0;
  q.on('failed', () => { failed += 1; });
  await assert.rejects(
    q.add(async () => { throw new Error('always'); }, { id: 'doomed', retries: 2, data: { x: 1 } }),
    /always/,
  );
  assert.equal(failed, 1);
  const dead = q.deadLetter();
  assert.equal(dead.length, 1);
  assert.equal(dead[0].id, 'doomed');
  assert.equal(dead[0].attempts, 3); // first attempt + 2 retries
  assert.equal(dead[0].error.message, 'always');
  assert.deepEqual(dead[0].data, { x: 1 });
});

test('exponential backoff doubles the delay when jitter is off', async () => {
  const q = new JobQueue({ retryDelay: 10, backoffFactor: 2, jitter: false });
  const delays = [];
  q.on('retrying', ({ delay }) => delays.push(delay));
  await assert.rejects(q.add(async () => { throw new Error('x'); }, { retries: 3 }));
  assert.deepEqual(delays, [10, 20, 40]);
});

test('jitter keeps backoff within 50%-100% of computed delay', async () => {
  const q = new JobQueue({ retryDelay: 100, jitter: true });
  const delays = [];
  q.on('retrying', ({ delay }) => delays.push(delay));
  // Short-circuit the actual wait by cancelling after first retry is queued.
  const p = q.add(async () => { throw new Error('x'); }, { retries: 1 });
  await sleep(20);
  assert.equal(delays.length, 1);
  assert.ok(delays[0] >= 50 && delays[0] <= 100, `delay ${delays[0]} out of bounds`);
  assert.equal(q.cancel(p.id), true);
  await assert.rejects(p, CancelledError);
});

test('per-job timeout rejects with TimeoutError', async () => {
  const q = new JobQueue();
  await assert.rejects(
    q.add(async () => { await sleep(100); return 'late'; }, { timeout: 20 }),
    (err) => err instanceof TimeoutError && err.code === 'JOB_TIMEOUT',
  );
  assert.equal(q.deadLetter()[0].error.name, 'TimeoutError');
});

test('timeout aborts the context signal', async () => {
  const q = new JobQueue();
  let aborted = false;
  await assert.rejects(q.add(async (_d, { signal }) => {
    signal.addEventListener('abort', () => { aborted = true; });
    await sleep(80);
  }, { timeout: 15 }), TimeoutError);
  assert.equal(aborted, true);
});

test('pause stops new jobs and resume restarts them', async () => {
  const q = new JobQueue({ concurrency: 1 });
  q.pause();
  let ran = false;
  const p = q.add(async () => { ran = true; });
  await sleep(30);
  assert.equal(ran, false);
  assert.equal(q.isPaused, true);
  assert.equal(q.pendingCount, 1);
  q.resume();
  await p;
  assert.equal(ran, true);
});

test('drain resolves only when pending and active reach zero', async () => {
  const q = new JobQueue({ concurrency: 2 });
  const done = [];
  q.add(async () => { await sleep(30); done.push(1); });
  q.add(async () => { await sleep(10); done.push(2); });
  await q.drain();
  assert.deepEqual(done.sort(), [1, 2]);
  assert.equal(q.stats().active, 0);
});

test('onIdle resolves immediately on an empty queue', async () => {
  const q = new JobQueue();
  await q.onIdle(); // would hang the test if it never resolved
  assert.equal(q.stats().added, 0);
});

test('stats report counts accurately', async () => {
  const q = new JobQueue({ concurrency: 2, retryDelay: 5, jitter: false });
  await Promise.allSettled([
    q.add(async () => 'a'),
    q.add(async () => { throw new Error('b'); }),
    q.add(async (_d, { attempt }) => {
      if (attempt === 1) throw new Error('c');
      return 'c';
    }, { retries: 1 }),
  ]);
  const s = q.stats();
  assert.equal(s.added, 3);
  assert.equal(s.completed, 2);
  assert.equal(s.failed, 1);
  assert.equal(s.retried, 1);
  assert.equal(s.deadLetter, 1);
  assert.equal(s.pending, 0);
  assert.equal(s.active, 0);
  assert.equal(s.concurrency, 2);
});

test('completed event carries id, result and attempts', async () => {
  const q = new JobQueue();
  const events = [];
  q.on('completed', (e) => events.push(e));
  await q.add(async () => 'hello', { id: 'greet' });
  assert.deepEqual(events, [{ id: 'greet', result: 'hello', attempts: 1 }]);
});

test('graceful shutdown drains pending jobs and rejects new ones', async () => {
  const q = new JobQueue({ concurrency: 1 });
  const order = [];
  q.add(async () => { await sleep(20); order.push(1); });
  q.add(async () => { order.push(2); });
  const stats = await q.shutdown();
  assert.deepEqual(order, [1, 2]);
  assert.equal(stats.completed, 2);
  assert.throws(() => q.add(async () => {}), ShutdownError);
});

test('shutdown with timeout cancels still-pending jobs', async () => {
  const q = new JobQueue({ concurrency: 1 });
  const slow = q.add(async () => { await sleep(80); return 'slow'; });
  const waiting = q.add(async () => 'waiting');
  const stats = await q.shutdown({ timeout: 20 });
  await assert.rejects(waiting, CancelledError);
  assert.equal(stats.cancelled, 1);
  assert.equal(await slow, 'slow'); // running job is not force-stopped
});

test('cancel removes a pending job and rejects its promise', async () => {
  const q = new JobQueue({ concurrency: 1 });
  q.pause();
  const p = q.add(async () => 'never', { id: 'victim' });
  assert.equal(q.cancel('victim'), true);
  assert.equal(q.cancel('victim'), false);
  await assert.rejects(p, CancelledError);
  assert.equal(q.stats().cancelled, 1);
  q.resume();
  await q.drain();
});

test('clear cancels all pending jobs but not running ones', async () => {
  const q = new JobQueue({ concurrency: 1 });
  const running = q.add(async () => { await sleep(30); return 'ran'; });
  const a = q.add(async () => 'a');
  const b = q.add(async () => 'b');
  assert.equal(q.clear(), 2);
  await assert.rejects(a, CancelledError);
  await assert.rejects(b, CancelledError);
  assert.equal(await running, 'ran');
});

test('validation rejects bad options', () => {
  assert.throws(() => new JobQueue({ concurrency: 0 }), TypeError);
  assert.throws(() => new JobQueue({ concurrency: 1.5 }), TypeError);
  const q = new JobQueue();
  assert.throws(() => q.add('not-a-function'), TypeError);
  assert.throws(() => q.add(async () => {}, { retries: -1 }), TypeError);
  assert.throws(() => q.add(async () => {}, { delay: -5 }), TypeError);
  assert.throws(() => q.setConcurrency(0), TypeError);
});

test('handler receives data and context with attempt number', async () => {
  const q = new JobQueue();
  const seen = [];
  const result = await q.add(async (data, ctx) => {
    seen.push([data, ctx.id, ctx.attempt, ctx.signal instanceof AbortSignal]);
    return data.n * 2;
  }, { id: 'ctx-job', data: { n: 21 } });
  assert.equal(result, 42);
  assert.deepEqual(seen, [[{ n: 21 }, 'ctx-job', 1, true]]);
});

test('duplicate pending/active id throws', async () => {
  const q = new JobQueue();
  q.pause();
  const p = q.add(async () => {}, { id: 'dup' });
  assert.throws(() => q.add(async () => {}, { id: 'dup' }), /already exists/);
  q.resume();
  await p;
  await q.add(async () => {}, { id: 'dup' }); // reusable after completion
});

test('setConcurrency raises throughput immediately', async () => {
  const q = new JobQueue({ concurrency: 1 });
  let active = 0; let maxActive = 0;
  const jobs = Array.from({ length: 4 }, () => q.add(async () => {
    active += 1; maxActive = Math.max(maxActive, active);
    await sleep(30);
    active -= 1;
  }));
  await sleep(5);
  q.setConcurrency(4);
  await Promise.all(jobs);
  assert.ok(maxActive > 1, `maxActive was ${maxActive}`);
});

test('deadLetter returns a copy that cannot mutate internal state', async () => {
  const q = new JobQueue();
  await assert.rejects(q.add(async () => { throw new Error('x'); }));
  const copy = q.deadLetter();
  copy[0].error.message = 'tampered';
  copy.length = 0;
  assert.equal(q.deadLetter().length, 1);
  assert.equal(q.deadLetter()[0].error.message, 'x');
});

test('ESM entry point exposes JobQueue', async () => {
  const esm = await import('../index.mjs');
  assert.equal(typeof esm.JobQueue, 'function');
  assert.equal(esm.default, esm.JobQueue);
  const q = new esm.JobQueue();
  assert.equal(await q.add(async () => 'esm ok'), 'esm ok');
});

test('enqueue is an alias for add', async () => {
  const q = new JobQueue();
  assert.equal(await q.enqueue(async () => 'alias'), 'alias');
});
