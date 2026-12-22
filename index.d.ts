import { EventEmitter } from 'node:events';

export interface QueueOptions {
  /** Max jobs running at the same time. Default 1. */
  concurrency?: number;
  /** Default retries after the first attempt. Default 0. */
  maxRetries?: number;
  /** Base backoff delay in ms. Default 100. */
  retryDelay?: number;
  /** Exponential multiplier per retry. Default 2. */
  backoffFactor?: number;
  /** Cap for the backoff delay in ms. Default 30000. */
  maxRetryDelay?: number;
  /** Randomise backoff to 50%-100% of the computed delay. Default true. */
  jitter?: boolean;
  /** Default per-attempt timeout in ms (0 = none). Default 0. */
  timeout?: number;
}

export interface JobOptions<TData = unknown> {
  /** Custom job id; must be unique among pending/active jobs. */
  id?: string;
  /** Payload passed as the handler's first argument. */
  data?: TData;
  /** Higher runs first; FIFO within equal priority. Default 0. */
  priority?: number;
  /** Delay in ms before the job becomes ready. Default 0. */
  delay?: number;
  /** Absolute time the job becomes ready; overrides delay. */
  runAt?: Date | number;
  /** Retries after the first attempt. */
  retries?: number;
  /** Alias for retries. */
  maxRetries?: number;
  /** Base backoff delay in ms for this job. */
  retryDelay?: number;
  /** Per-attempt timeout in ms (0 = none). */
  timeout?: number;
}

export interface JobContext<TData = unknown> {
  id: string;
  /** Current attempt number, starting at 1. */
  attempt: number;
  /** Aborted when the attempt times out. */
  signal: AbortSignal;
  data: TData;
}

export type JobHandler<TData = unknown, TResult = unknown> = (
  data: TData,
  context: JobContext<TData>,
) => TResult | Promise<TResult>;

export interface QueueStats {
  pending: number;
  delayed: number;
  active: number;
  added: number;
  completed: number;
  failed: number;
  retried: number;
  cancelled: number;
  deadLetter: number;
  concurrency: number;
  paused: boolean;
  shuttingDown: boolean;
}

export interface DeadLetterEntry<TData = unknown> {
  id: string;
  data: TData;
  attempts: number;
  priority: number;
  addedAt: number;
  failedAt: number;
  error: { name: string; message: string; code?: string };
}

export interface JobPromise<TResult> extends Promise<TResult> {
  id: string;
}

export class TimeoutError extends Error {
  code: 'JOB_TIMEOUT';
  jobId: string;
  timeout: number;
  constructor(jobId: string, timeout: number);
}

export class CancelledError extends Error {
  code: 'JOB_CANCELLED';
  jobId: string;
  constructor(jobId: string);
}

export class ShutdownError extends Error {
  code: 'QUEUE_SHUTDOWN';
  constructor(message?: string);
}

/**
 * In-memory job queue. Jobs are not persisted and are lost on restart;
 * this is not a Redis-backed or multi-process queue.
 *
 * Events: added, started, completed, retrying, failed (final only),
 * deadLetter, cancelled, paused, resumed, idle, shutdown.
 */
export class JobQueue extends EventEmitter {
  constructor(options?: QueueOptions);
  readonly isPaused: boolean;
  readonly pendingCount: number;
  readonly activeCount: number;
  concurrency: number;

  add<TData = unknown, TResult = unknown>(
    handler: JobHandler<TData, TResult>,
    options?: JobOptions<TData>,
  ): JobPromise<TResult>;
  enqueue<TData = unknown, TResult = unknown>(
    handler: JobHandler<TData, TResult>,
    options?: JobOptions<TData>,
  ): JobPromise<TResult>;

  pause(): void;
  resume(): void;
  setConcurrency(n: number): void;
  cancel(id: string): boolean;
  clear(): number;
  onIdle(): Promise<void>;
  drain(): Promise<void>;
  stats(): QueueStats;
  deadLetter<TData = unknown>(): DeadLetterEntry<TData>[];
  getDeadLetter<TData = unknown>(): DeadLetterEntry<TData>[];
  shutdown(options?: { timeout?: number }): Promise<QueueStats>;
}

export default JobQueue;
