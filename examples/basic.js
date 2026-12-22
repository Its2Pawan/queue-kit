'use strict';
// Run: node examples/basic.js
// Shows concurrency (2 jobs at once), priority, and a flaky job retrying.
const { JobQueue } = require('../index.cjs');

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function main() {
  const queue = new JobQueue({ concurrency: 2, retryDelay: 50, jitter: false });

  queue.on('started', ({ id, attempt }) => console.log(`started   ${id} (attempt ${attempt})`));
  queue.on('retrying', ({ id, attempt, delay }) =>
    console.log(`retrying  ${id} after attempt ${attempt}, next try in ${delay}ms`));
  queue.on('completed', ({ id, result }) => console.log(`completed ${id} -> ${result}`));
  queue.on('failed', ({ id, error }) => console.log(`failed    ${id}: ${error.message}`));

  // Two slow jobs fill both concurrency slots; the rest wait their turn.
  const jobs = [
    queue.add(async () => { await sleep(120); return 'email-1 sent'; }, { id: 'email-1' }),
    queue.add(async () => { await sleep(120); return 'email-2 sent'; }, { id: 'email-2' }),
    // Higher priority: jumps ahead of the normal job added before it.
    queue.add(async () => { await sleep(30); return 'urgent done'; }, { id: 'urgent', priority: 10 }),
    queue.add(async () => { await sleep(30); return 'normal done'; }, { id: 'normal' }),
    // Flaky job: fails twice, succeeds on the third attempt.
    queue.add(async (_data, { attempt }) => {
      if (attempt < 3) throw new Error(`flaky failure #${attempt}`);
      return 'flaky finally worked';
    }, { id: 'flaky', retries: 3 }),
    // Always fails: lands in the dead-letter list after its retries.
    queue.add(async () => { throw new Error('permanent failure'); }, { id: 'doomed', retries: 1 }),
  ];

  const results = await Promise.allSettled(jobs);
  console.log('results:', results.map((r) => r.status).join(', '));
  console.log('stats:', queue.stats());
  console.log('dead-letter:', queue.deadLetter().map((e) => `${e.id} (${e.error.message}, ${e.attempts} attempts)`));

  await queue.shutdown();
  console.log('shutdown complete');
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
