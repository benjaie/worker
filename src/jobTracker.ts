import { SECOND } from "./cronConstants.ts";
import type { Deferred } from "./deferred.ts";
import defer from "./deferred.ts";
import type {
  DbJob,
  EnhancedWithPgClient,
  Job,
  TaskList,
  WorkerPool,
} from "./interfaces.ts";
import type { CompiledSharedOptions } from "./lib.ts";
import { mayHaveCommitted, sleep, withRetries } from "./lib.ts";
import { batchGetJobs } from "./sql/getJobs.ts";
import { returnJobs } from "./sql/returnJobs.ts";

// Fetches share a window until cleanup finishes. A reply delayed across
// multiple cleanups must be checked against each of their cutoffs.
interface FetchWindow {
  cutoff?: Date;
  next?: FetchWindow;
}

function conflictsWithRecovery(start: FetchWindow, rawLockedAt: string) {
  // Date drops the last three digits of the six-digit fractional second.
  const lockedAt =
    Date.parse(rawLockedAt) + Number(rawLockedAt.slice(23, 26)) / 1000;
  for (let w: FetchWindow | undefined = start; w?.cutoff; w = w.next) {
    if (lockedAt <= w.cutoff.getTime()) {
      return true;
    }
  }
  return false;
}

/** All acquisitions, including the local queue's, use the pool's locked_by. */
export function makeJobTracker(
  ctx: CompiledSharedOptions,
  withPgClient: EnhancedWithPgClient,
  tasks: TaskList,
  pool: Pick<WorkerPool, "id" | "_active">,
  onRunOnceError?: (error: unknown) => void,
) {
  const { getJobsRecoveryDelay: delay, useNodeTime } =
    ctx.resolvedPreset.worker;
  // Leave room for skew in either direction, even with a shorter delay.
  const clockSkew = Math.min(5 * SECOND, delay / 10);
  // Track by object identity so a late write for a previous attempt cannot
  // remove a newer claim of the same job.
  const known = new Set<DbJob>();
  const failedWrites = new Set<DbJob>();
  let awaitingWrites: Deferred | null = null;
  let retryingFetch: Deferred | null = null;

  type Failure = { at: number; due: number };
  const pending: Failure[] = [];
  let timer: NodeJS.Timeout | undefined;
  let recovering: Promise<void> | null = null;
  let currentWindow: FetchWindow = {};

  async function recover({ at, due }: Failure) {
    // Shutdown can start before the disconnected backend has committed.
    // Time spent draining tasks and writes counts towards the delay.
    const remaining = Math.ceil(due - performance.now());
    if (remaining > 0) {
      await sleep(remaining);
    }
    if (onRunOnceError) {
      return returnJobs(ctx, withPgClient, pool.id, "all");
    }
    // Sample the database clock after reconnecting. Subtract the elapsed
    // time since the failure, including any wait for a connection.
    const failedAt = useNodeTime
      ? at
      : await withPgClient(async (client) => {
          const elapsed = performance.now() - at;
          const { rows } = await client.query(
            "select extract(epoch from clock_timestamp()) * 1000 as ms",
          );
          return Math.ceil(Number(rows[0].ms) - elapsed);
        });
    const cutoff = new Date(failedAt + clockSkew);
    // Record the cutoff before snapshotting known jobs. Even cleanup itself
    // can commit and lose its reply.
    currentWindow.cutoff = cutoff;
    try {
      await returnJobs(ctx, withPgClient, pool.id, [...known], cutoff);
    } finally {
      currentWindow.next = {};
      currentWindow = currentWindow.next;
    }
  }

  function scheduleRecovery() {
    if (
      onRunOnceError ||
      !pool._active ||
      !pending.length ||
      timer ||
      recovering
    ) {
      return;
    }
    const wait = Math.max(1, Math.ceil(pending[0].due - performance.now()));
    timer = setTimeout(() => {
      startRecovery(false).catch((error) => {
        ctx.logger.error(`Failed to recover lost jobs: ${error}`, { error });
      });
    }, wait);
  }

  function startRecovery(flushAll: boolean) {
    clearTimeout(timer);
    timer = undefined;
    // Coalesce only failures whose grace periods have elapsed.
    const now = performance.now();
    let failure = pending.shift()!;
    while (pending.length && (flushAll || pending[0].due <= now)) {
      failure = pending.shift()!;
    }
    recovering = recover(failure)
      .catch((error) => {
        // Any later cleanup also covers the failed one.
        if (pool._active && !pending.length) {
          pending.push({ at: failure.at, due: performance.now() + delay });
        }
        throw error;
      })
      .finally(() => {
        recovering = null;
        scheduleRecovery();
      });
    return recovering;
  }

  async function flush() {
    while (recovering || pending.length) {
      await (recovering ?? startRecovery(true));
    }
  }

  function getJobs(flagsToSkip: string[] | null, batchSize: number) {
    let retry: Deferred | null = null;
    const paused = () =>
      awaitingWrites ?? (retryingFetch !== retry ? retryingFetch : null);
    const fetch = async (): Promise<Job[]> => {
      while (pool._active) {
        if (paused()) {
          await paused();
          continue;
        }
        const attempt = { submitted: false };
        let claimed = false;
        const window = currentWindow;
        try {
          const jobs = await batchGetJobs(
            ctx,
            withPgClient,
            tasks,
            pool.id,
            flagsToSkip,
            batchSize,
            attempt,
          );
          if (!jobs.length) {
            return jobs;
          }
          claimed = true;
          if (
            window.cutoff &&
            conflictsWithRecovery(window, jobs[0].rawLockedAt)
          ) {
            // Cleanup may already have released these jobs. All locks from
            // this statement share one timestamp. Return any still ours.
            await returnJobs(ctx, withPgClient, pool.id, jobs);
            continue;
          }
          for (const job of jobs) {
            known.add(job);
          }
          // A write or another fetch may have failed while we were fetching.
          while (pool._active && paused()) {
            await paused();
          }
          if (!pool._active) {
            for (const job of jobs) {
              known.delete(job);
            }
            await returnJobs(ctx, withPgClient, pool.id, jobs);
            return [];
          }
          return jobs;
        } catch (e) {
          if (claimed || (attempt.submitted && mayHaveCommitted(e))) {
            const now = performance.now();
            pending.push({
              at: useNodeTime ? Date.now() : now,
              due: now + delay,
            });
            scheduleRecovery();
          }
          if (onRunOnceError) {
            onRunOnceError(e);
          } else if (!retryingFetch) {
            // Let one fetch retry while the others wait for the connection.
            retryingFetch = retry = defer();
          }
          throw e;
        }
      }
      return [];
    };
    return (onRunOnceError ? fetch() : withRetries(fetch)()).finally(() => {
      if (retry) {
        retryingFetch = null;
        retry.resolve();
      }
    });
  }

  /** Called for each attempt to complete, fail or return jobs. */
  async function release(jobs: readonly DbJob[], write: Promise<void>) {
    try {
      await write;
    } catch (e) {
      awaitingWrites ??= defer();
      for (const job of jobs) {
        failedWrites.add(job);
      }
      throw e;
    }
    for (const job of jobs) {
      known.delete(job);
      failedWrites.delete(job);
    }
    if (awaitingWrites && failedWrites.size === 0) {
      awaitingWrites.resolve();
      awaitingWrites = null;
    }
  }

  return {
    getJobs,
    release,
    get paused() {
      return awaitingWrites ?? retryingFetch;
    },
    stop() {
      clearTimeout(timer);
      // Let workers exit even if a failed write exhausted its retries.
      awaitingWrites?.resolve();
      retryingFetch?.resolve();
    },
    flush,
    returnJobs(jobs: Job[]) {
      return release(jobs, returnJobs(ctx, withPgClient, pool.id, jobs));
    },
  };
}

export type JobTracker = ReturnType<typeof makeJobTracker>;
