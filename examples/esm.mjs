// Run: node examples/esm.mjs
import { JobQueue } from '../index.mjs';

const queue = new JobQueue({ concurrency: 2 });

const delayed = queue.add(
  async (data) => `hello ${data.name}`,
  { data: { name: 'Pawan' }, delay: 50 },
);
const scheduled = queue.add(async () => 'scheduled job ran', { runAt: Date.now() + 20 });

console.log(await scheduled);
console.log(await delayed);
await queue.drain();
console.log('idle, stats:', queue.stats());
