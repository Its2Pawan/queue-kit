'use strict';

/**
 * @its2pawan/queue-kit — a zero-dependency, in-memory job queue for Node.js >= 18.
 *
 * IMPORTANT: this queue is in-memory only. Jobs are NOT persisted and are
 * lost when the process restarts. It is not Redis-backed and does not share
 * work across processes or machines. Use it for single-process background
 * work (emails, image resizing, webhook retries inside one service, ...).
 */

const { EventEmitter } = require('node:events');

/**
 * @typedef {object} QueueOptions
 * @property {number} [concurrency=1] Max jobs running at the same time.
 * @property {number} [maxRetries=0] Default retries after the first attempt.
 * @property {number} [retryDelay=100] Base backoff delay in ms.
 * @property {number} [backoffFactor=2] Exponential multiplier per retry.
 * @property {number} [maxRetryDelay=30000] Cap for the backoff delay in ms.
 * @property {boolean} [jitter=true] Randomise backoff to 50%-100% of computed delay.
 * @property {number} [timeout=0] Default per-attempt timeout in ms (0 = none).
 */

/**
 * @typedef {object} JobOptions
 * @property {string} [id] Custom job id (must be unique among pending/active jobs).
 * @property {*} [data] Payload passed as the handler's first argument.
 * @property {number} [priority=0] Higher runs first; FIFO within equal priority.
 * @property {number} [delay=0] Delay in ms before the job becomes ready.
 * @property {Date|number} [runAt] Absolute time the job becomes ready (overrides delay).
 * @property {number} [retries] Retries after the first attempt (alias: maxRetries).
 * @property {number} [maxRetries] Alias for retries.
 * @property {number} [retryDelay] Base backoff delay in ms for this job.
 * @property {number} [timeout] Per-attempt timeout in ms (0 = none).
 */

/**
 * @typedef {object} JobContext
 * @property {string} id Job id.
 * @property {number} attempt Current attempt number, starting at 1.
 * @property {AbortSignal} signal Aborted when the attempt times out.
 * @property {*} data The job payload.
 */

/** Error thrown/rejected when a job attempt exceeds its timeout. */
class TimeoutError extends Error {
  /** @param {string} jobId @param {number} timeout */
  constructor(jobId, timeout) {
    super(`Job "${jobId}" timed out after ${timeout}ms`);
    this.name = 'TimeoutError';
    this.code = 'JOB_TIMEOUT';
    this.jobId = jobId;
    this.timeout = timeout;
  }
}

/** Error used when a pending job is cancelled or cleared. */
class CancelledError extends Error {
  /** @param {string} jobId */
  constructor(jobId) {
    super(`Job "${jobId}" was cancelled`);
    this.name = 'CancelledError';
    this.code = 'JOB_CANCELLED';
    this.jobId = jobId;
  }
}

/** Error used when adding to / draining a shut-down queue. */
class ShutdownError extends Error {
  constructor(message = 'Queue is shut down and no longer accepts jobs') {
    super(message);
    this.name = 'ShutdownError';
    this.code = 'QUEUE_SHUTDOWN';
  }
}

function assertNonNegativeInt(value, name) {
  if (!Number.isInteger(value) || value < 0) {
    throw new TypeError(`${name} must be a non-negative integer, got ${value}`);
  }
}
function assertNonNegativeNumber(value, name) {
  if (typeof value !== 'number' || !Number.isFinite(value) || value < 0) {
    throw new TypeError(`${name} must be a finite number >= 0, got ${value}`);
  }
}

/**
 * In-memory job queue with priority, delay/scheduling, a concurrency limit,
 * retries with exponential backoff + jitter, per-job timeouts, pause/resume,
 * drain/onIdle, events, stats, a dead-letter list and graceful shutdown.
 *
 * Events (payload is a plain object):
 * - `added`      { id, priority }
 * - `started`    { id, attempt }
 * - `completed`  { id, result, attempts }
 * - `retrying`   { id, attempt, nextAttempt, delay, error }
 * - `failed`     { id, error, attempts }  (final failure only, after retries)
 * - `deadLetter` { id, error, attempts }  (same moment as `failed`)
 * - `cancelled`  { id }
 * - `paused` / `resumed` {}
 * - `idle`       {}  (pending + active reached 0)
 * - `shutdown`   { stats }
 *
 * @extends EventEmitter
 */
class JobQueue extends EventEmitter {
  /** @param {QueueOptions} [options] */
  constructor(options = {}) {
    super();
    const {
      concurrency = 1,
      maxRetries = 0,
      retryDelay = 100,
      backoffFactor = 2,
      maxRetryDelay = 30000,
      jitter = true,
      timeout = 0,
    } = options;

    if (!Number.isInteger(concurrency) || concurrency < 1) {
      throw new TypeError(`concurrency must be a positive integer, got ${concurrency}`);
    }
    assertNonNegativeInt(maxRetries, 'maxRetries');
    assertNonNegativeNumber(retryDelay, 'retryDelay');
    assertNonNegativeNumber(maxRetryDelay, 'maxRetryDelay');
    assertNonNegativeNumber(timeout, 'timeout');
    if (typeof backoffFactor !== 'number' || !(backoffFactor >= 1)) {
      throw new TypeError(`backoffFactor must be a number >= 1, got ${backoffFactor}`);
    }

    this.concurrency = concurrency;
    this.defaults = { maxRetries, retryDelay, backoffFactor, maxRetryDelay, jitter: Boolean(jitter), timeout };

    /** @private */ this._pending = []; // jobs waiting (ready or delayed)
    /** @private */ this._active = new Map(); // id -> job
    /** @private */ this._deadLetter = [];
    /** @private */ this._paused = false;
    /** @private */ this._shuttingDown = false;
    /** @private */ this._shutdownPromise = null;
    /** @private */ this._seq = 0;
    /** @private */ this._wakeTimer = null;
    /** @private */ this._idleWaiters = [];
    /** @private */
    this._counts = { added: 0, completed: 0, failed: 0, retried: 0, cancelled: 0 };
  }

  /** Whether the queue is paused. @returns {boolean} */
  get isPaused() { return this._paused; }

  /** Number of jobs waiting (including delayed). @returns {number} */
  get pendingCount() { return this._pending.length; }

  /** Number of jobs currently running. @returns {number} */
  get activeCount() { return this._active.size; }

  /**
   * Add a job. The handler is called as `handler(data, context)` and may be
   * async. Returns a Promise for the handler's result, augmented with `.id`.
   * Awaiting it still throws on final failure, but ignoring it will not crash
   * the process with an unhandled rejection.
   *
   * @template T
   * @param {(data: *, context: JobContext) => T|Promise<T>} handler
   * @param {JobOptions} [options]
   * @returns {Promise<T> & { id: string }}
   */
  add(handler, options = {}) {
    if (this._shuttingDown) throw new ShutdownError();
    if (typeof handler !== 'function') {
      throw new TypeError(`handler must be a function, got ${typeof handler}`);
    }
    const priority = options.priority ?? 0;
    if (typeof priority !== 'number' || !Number.isFinite(priority)) {
      throw new TypeError(`priority must be a finite number, got ${priority}`);
    }
    const retries = options.retries ?? options.maxRetries ?? this.defaults.maxRetries;
    assertNonNegativeInt(retries, 'retries');
    const delay = options.delay ?? 0;
    assertNonNegativeNumber(delay, 'delay');
    const timeout = options.timeout ?? this.defaults.timeout;
    assertNonNegativeNumber(timeout, 'timeout');
    const retryDelay = options.retryDelay ?? this.defaults.retryDelay;
    assertNonNegativeNumber(retryDelay, 'retryDelay');

    let readyAt = Date.now() + delay;
    if (options.runAt !== undefined) {
      const t = options.runAt instanceof Date ? options.runAt.getTime() : options.runAt;
      if (typeof t !== 'number' || !Number.isFinite(t)) {
        throw new TypeError('runAt must be a Date or a millisecond timestamp');
      }
      readyAt = t;
    }

    const id = options.id !== undefined ? String(options.id) : `job-${++this._seq}`;
    if (this._active.has(id) || this._pending.some((j) => j.id === id)) {
      throw new Error(`A pending or active job with id "${id}" already exists`);
    }

    let resolve; let reject;
    const promise = new Promise((res, rej) => { resolve = res; reject = rej; });
    promise.catch(() => {}); // mark handled; awaiters still see the rejection
    promise.id = id;

    const job = {
      id, handler, data: options.data, priority, retries, timeout, retryDelay,
      readyAt, seq: ++this._seq, attempt: 0, addedAt: Date.now(), resolve, reject,
    };
    this._pending.push(job);
    this._counts.added += 1;
    this.emit('added', { id, priority });
    this._pump();
    return promise;
  }

  /** Alias for {@link JobQueue#add}. */
  enqueue(handler, options) { return this.add(handler, options); }

  /** Pause starting new jobs. Running jobs keep running. */
  pause() {
    if (!this._paused) { this._paused = true; this.emit('paused', {}); }
  }

  /** Resume starting jobs after {@link JobQueue#pause}. */
  resume() {
    if (this._paused) { this._paused = false; this.emit('resumed', {}); this._pump(); }
  }

  /**
   * Change the concurrency limit. Raising it immediately starts more jobs.
   * @param {number} n Positive integer.
   */
  setConcurrency(n) {
    if (!Number.isInteger(n) || n < 1) {
      throw new TypeError(`concurrency must be a positive integer, got ${n}`);
    }
    this.concurrency = n;
    this._pump();
  }

  /**
   * Cancel a pending (not yet running) job. Its promise rejects with
   * CancelledError. Returns false if the job is running or unknown.
   * @param {string} id @returns {boolean}
   */
  cancel(id) {
    const idx = this._pending.findIndex((j) => j.id === String(id));
    if (idx === -1) return false;
    const [job] = this._pending.splice(idx, 1);
    this._counts.cancelled += 1;
    job.reject(new CancelledError(job.id));
    this.emit('cancelled', { id: job.id });
    this._scheduleWake();
    this._checkIdle();
    return true;
  }

  /**
   * Cancel every pending job (running jobs are untouched).
   * @returns {number} How many jobs were cancelled.
   */
  clear() {
    const jobs = this._pending.splice(0);
    for (const job of jobs) {
      this._counts.cancelled += 1;
      job.reject(new CancelledError(job.id));
      this.emit('cancelled', { id: job.id });
    }
    this._scheduleWake();
    this._checkIdle();
    return jobs.length;
  }

  /**
   * Promise that resolves when no jobs are pending or active.
   * Note: while paused with pending jobs, this waits until resume().
   * @returns {Promise<void>}
   */
  onIdle() {
    if (this._pending.length === 0 && this._active.size === 0) return Promise.resolve();
    return new Promise((resolve) => this._idleWaiters.push(resolve));
  }

  /** Alias for {@link JobQueue#onIdle}. @returns {Promise<void>} */
  drain() { return this.onIdle(); }

  /**
   * Snapshot of queue counters.
   * @returns {{pending:number, delayed:number, active:number, added:number,
   *   completed:number, failed:number, retried:number, cancelled:number,
   *   deadLetter:number, concurrency:number, paused:boolean, shuttingDown:boolean}}
   */
  stats() {
    const now = Date.now();
    return {
      pending: this._pending.length,
      delayed: this._pending.filter((j) => j.readyAt > now).length,
      active: this._active.size,
      added: this._counts.added,
      completed: this._counts.completed,
      failed: this._counts.failed,
      retried: this._counts.retried,
      cancelled: this._counts.cancelled,
      deadLetter: this._deadLetter.length,
      concurrency: this.concurrency,
      paused: this._paused,
      shuttingDown: this._shuttingDown,
    };
  }

  /**
   * Jobs that failed after exhausting all retries (a copy; mutating it does
   * not affect the queue).
   * @returns {Array<{id:string, data:*, attempts:number, priority:number,
   *   addedAt:number, failedAt:number,
   *   error:{name:string, message:string, code:(string|undefined)}}>}
   */
  deadLetter() {
    return this._deadLetter.map((entry) => ({ ...entry, error: { ...entry.error } }));
  }

  /** Alias for {@link JobQueue#deadLetter}. */
  getDeadLetter() { return this.deadLetter(); }

  /**
   * Graceful shutdown: stop accepting new jobs, un-pause, and wait for
   * pending + active jobs to finish. If `timeout` ms pass first, remaining
   * pending jobs are cancelled (running jobs cannot be force-stopped in JS;
   * their handlers keep running, but shutdown resolves anyway).
   * @param {{timeout?: number}} [options] timeout 0/omitted = wait forever.
   * @returns {Promise<object>} Final stats snapshot.
   */
  shutdown(options = {}) {
    if (this._shutdownPromise) return this._shutdownPromise;
    const timeout = options.timeout ?? 0;
    assertNonNegativeNumber(timeout, 'timeout');
    this._shuttingDown = true;
    this._paused = false;
    this._pump();

    this._shutdownPromise = (async () => {
      if (timeout > 0) {
        let timer;
        const timedOut = new Promise((resolve) => { timer = setTimeout(() => resolve(true), timeout); });
        const idle = this.onIdle().then(() => false);
        if (await Promise.race([idle, timedOut])) {
          this.clear(); // cancel whatever is still pending
        }
        clearTimeout(timer);
      } else {
        await this.onIdle();
      }
      const stats = this.stats();
      this.emit('shutdown', { stats });
      return stats;
    })();
    return this._shutdownPromise;
  }

  /** @private Start ready jobs up to the concurrency limit. */
  _pump() {
    if (this._paused) { this._scheduleWake(); return; }
    while (this._active.size < this.concurrency) {
      const now = Date.now();
      let bestIdx = -1;
      for (let i = 0; i < this._pending.length; i += 1) {
        const job = this._pending[i];
        if (job.readyAt > now) continue;
        if (bestIdx === -1
          || job.priority > this._pending[bestIdx].priority
          || (job.priority === this._pending[bestIdx].priority && job.seq < this._pending[bestIdx].seq)) {
          bestIdx = i;
        }
      }
      if (bestIdx === -1) break;
      const [job] = this._pending.splice(bestIdx, 1);
      this._active.set(job.id, job);
      // Intentionally not awaited: _run handles its own errors.
      this._run(job);
    }
    this._scheduleWake();
  }

  /** @private Wake up when the next delayed job becomes ready. */
  _scheduleWake() {
    if (this._wakeTimer) { clearTimeout(this._wakeTimer); this._wakeTimer = null; }
    if (this._paused || this._pending.length === 0) return;
    const now = Date.now();
    const nextReady = Math.min(...this._pending.map((j) => j.readyAt));
    if (nextReady > now && this._active.size < this.concurrency) {
      // Not unref'd on purpose: a delayed job should keep the process alive.
      this._wakeTimer = setTimeout(() => { this._wakeTimer = null; this._pump(); }, nextReady - now);
    }
  }

  /** @private Backoff for the retry after attempt `attempt` (1-based). */
  _backoffDelay(job, attempt) {
    const computed = Math.min(
      this.defaults.maxRetryDelay,
      job.retryDelay * (this.defaults.backoffFactor ** (attempt - 1)),
    );
    if (!this.defaults.jitter || computed === 0) return Math.round(computed);
    return Math.round(computed * (0.5 + Math.random() * 0.5)); // 50%-100% of computed
  }

  /** @private Run one attempt of a job. */
  async _run(job) {
    job.attempt += 1;
    const controller = new AbortController();
    this.emit('started', { id: job.id, attempt: job.attempt });
    try {
      const context = { id: job.id, attempt: job.attempt, signal: controller.signal, data: job.data };
      let result;
      if (job.timeout > 0) {
        let timer;
        const timeoutPromise = new Promise((_, reject) => {
          timer = setTimeout(() => {
            controller.abort();
            reject(new TimeoutError(job.id, job.timeout));
          }, job.timeout);
        });
        try {
          result = await Promise.race([
            Promise.resolve().then(() => job.handler(job.data, context)),
            timeoutPromise,
          ]);
        } finally {
          clearTimeout(timer);
        }
      } else {
        result = await job.handler(job.data, context);
      }
      this._active.delete(job.id);
      this._counts.completed += 1;
      job.resolve(result);
      this.emit('completed', { id: job.id, result, attempts: job.attempt });
    } catch (error) {
      this._active.delete(job.id);
      if (job.attempt <= job.retries) {
        const delay = this._backoffDelay(job, job.attempt);
        this._counts.retried += 1;
        job.readyAt = Date.now() + delay;
        this._pending.push(job);
        this.emit('retrying', {
          id: job.id, attempt: job.attempt, nextAttempt: job.attempt + 1, delay, error,
        });
      } else {
        this._counts.failed += 1;
        this._deadLetter.push({
          id: job.id,
          data: job.data,
          attempts: job.attempt,
          priority: job.priority,
          addedAt: job.addedAt,
          failedAt: Date.now(),
          error: {
            name: error && error.name ? error.name : 'Error',
            message: error && error.message ? error.message : String(error),
            code: error ? error.code : undefined,
          },
        });
        job.reject(error);
        this.emit('failed', { id: job.id, error, attempts: job.attempt });
        this.emit('deadLetter', { id: job.id, error, attempts: job.attempt });
      }
    }
    this._pump();
    this._checkIdle();
  }

  /** @private Resolve idle waiters when the queue empties. */
  _checkIdle() {
    if (this._pending.length === 0 && this._active.size === 0) {
      const waiters = this._idleWaiters.splice(0);
      for (const resolve of waiters) resolve();
      this.emit('idle', {});
    }
  }
}

module.exports = JobQueue;
module.exports.JobQueue = JobQueue;
module.exports.default = JobQueue;
module.exports.TimeoutError = TimeoutError;
module.exports.CancelledError = CancelledError;
module.exports.ShutdownError = ShutdownError;
