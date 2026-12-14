import { jest } from "@jest/globals";
import pg, { type Pool } from "pg";

import defer from "../src/deferred.ts";
import { makeWithPgClientFromPool } from "../src/helpers.ts";
import type { WorkerPool } from "../src/interfaces.ts";
import { makeJobTracker } from "../src/jobTracker.ts";
import { makeEnhancedWithPgClient, processSharedOptions } from "../src/lib.ts";
import { _runTaskList } from "../src/main.ts";
import { run, runOnce } from "../src/runner.ts";
import { batchFailJobs } from "../src/sql/failJobs.ts";
import {
  databaseDetails,
  ESCAPED_GRAPHILE_WORKER_SCHEMA as schema,
  getJobQueues,
  getJobs,
  reset,
  setupFakeTimers,
  sleep,
  sleepUntil,
  withPgPool,
} from "./helpers.ts";

function loseReply() {
  throw new Error("lost reply");
}

async function setup(pgPool: Pool, worker: GraphileConfig.WorkerOptions = {}) {
  await reset(pgPool, {});
  const ctx = processSharedOptions({ preset: { worker } });
  const tasks = { job1() {} };
  const connect = makeWithPgClientFromPool(pgPool);
  const replies: Array<() => void | Promise<void>> = [];
  const withPgClient = makeEnhancedWithPgClient(async (cb) => {
    const result = await connect(cb);
    // The statement has committed, but the worker has not seen the reply.
    await replies.shift()?.();
    return result;
  });
  const tracker = (id: string) =>
    makeJobTracker(ctx, withPgClient, tasks, { id, _active: true });
  const pool = tracker("pool");
  await pool.getJobs(null, 1); // Cache task IDs.
  await pgPool.query(`
    select ${schema}.add_job('job1', queue_name := 'q' || i,
      priority := i, run_at := '2000-01-01')
    from generate_series(1, 5) i
  `);
  async function loseFetch() {
    replies.push(loseReply);
    await expect(pool.getJobs(null, 1)).rejects.toThrow("lost reply");
  }
  return { ctx, withPgClient, tasks, tracker, pool, replies, loseFetch };
}

describe("lost getJobs replies", () => {
  setupFakeTimers();

  test("after a minute, refund only unknown old claims and release their queues", () =>
    withPgPool(async (pgPool) => {
      // Cross the end of British Summer Time between failures.
      jest.setSystemTime(new Date("2026-10-25T00:59:55Z"));
      const { pool, tracker, replies, loseFetch } = await setup(pgPool, {
        useNodeTime: true,
      });
      await tracker("other").getJobs(null, 1);
      const known = await pool.getJobs(null, 1);
      await loseFetch();
      const [later] = await pool.getJobs(null, 2);
      jest.advanceTimersByTime(10_000);
      // Lose another reply, this time for a job we previously knew about.
      await pool.returnJobs(known);
      await loseFetch();
      jest.advanceTimersByTime(40_000);
      await pool.returnJobs([later]);
      await loseFetch();
      jest.advanceTimersByTime(9_999);
      expect((await getJobs(pgPool)).every((job) => job.locked_by)).toBe(true);

      const recovered = defer();
      replies.push(() => recovered.resolve());
      jest.advanceTimersByTime(1);
      await recovered;
      const owners = ["other", "pool", null, "pool", "pool"];
      const jobs = await getJobs(pgPool);
      expect(jobs.map((j) => j.locked_by)).toEqual(owners);
      expect(jobs.map((j) => j.attempts)).toEqual([1, 1, 0, 1, 1]);
      const queues = await getJobQueues(pgPool);
      queues.sort((a, b) => a.queue_name.localeCompare(b.queue_name));
      expect(queues.map((q) => q.locked_by)).toEqual(owners);

      const next = defer();
      replies.push(() => next.resolve());
      jest.advanceTimersByTime(10_000);
      await next;
      expect((await getJobs(pgPool))[1]).toMatchObject({
        locked_by: null,
        attempts: 0,
      });
      expect((await getJobs(pgPool))[3].locked_by).toBe("pool");
      const last = defer();
      replies.push(() => last.resolve());
      jest.advanceTimersByTime(40_000);
      await last;
      expect((await getJobs(pgPool))[3].locked_by).toBeNull();
    }));

  test("refund genuine final attempts but leave removed and replaced jobs cancelled", () =>
    withPgPool(async (pgPool) => {
      const { pool, replies } = await setup(pgPool, { useNodeTime: true });
      await pgPool.query(`
        update ${schema}._private_jobs set key = 'k' || priority where priority <> 3;
        update ${schema}._private_jobs set max_attempts = 1 where priority in (2, 3);
      `);
      replies.push(loseReply);
      await expect(pool.getJobs(null, 4)).rejects.toThrow("lost reply");
      await pgPool.query(`
        select ${schema}.remove_job('k1');
        select ${schema}.add_job('job1', job_key := 'k2');
      `);
      jest.advanceTimersByTime(60_000);
      await pool.flush();
      const jobs = await getJobs(pgPool);
      expect(jobs.map((j) => j.attempts)).toEqual([32767, 32767, 0, 0, 0, 0]);
      expect(jobs.map((j) => j.is_available)).toEqual([
        false,
        false,
        true,
        true,
        true,
        true,
      ]);
      expect(jobs.every((j) => j.locked_by === null)).toBe(true);
      expect(
        (await getJobQueues(pgPool)).every((q) => q.locked_by === null),
      ).toBe(true);
    }));

  test("returning prefetched jobs handles cancellation and unsafe_dedupe on the final attempt", () =>
    withPgPool(async (pgPool) => {
      const { pool } = await setup(pgPool);
      await pgPool.query(`
        update ${schema}._private_jobs set max_attempts = 1;
        update ${schema}._private_jobs set key = 'cancel' where priority = 1;
        update ${schema}._private_jobs set key = 'dedupe' where priority = 2;
      `);
      const jobs = await pool.getJobs(null, 2);
      await pgPool.query(`
        select ${schema}.remove_job('cancel');
        select ${schema}.add_job('job1', job_key := 'dedupe', job_key_mode := 'unsafe_dedupe');
      `);
      await pool.returnJobs(jobs);
      expect(
        (await getJobs(pgPool)).slice(0, 2).map((j) => j.attempts),
      ).toEqual([32767, 0]);
    }));

  test("failing a cancelled task unlocks the job and queue without undoing cancellation", () =>
    withPgPool(async (pgPool) => {
      const { ctx, pool, withPgClient } = await setup(pgPool);
      await pgPool.query(`
        update ${schema}._private_jobs
          set key = 'k' || priority, job_queue_id = case when priority = 1 then job_queue_id end
      `);
      const jobs = await pool.getJobs(null, 2);
      await pgPool.query(`
        select ${schema}.remove_job('k1');
        select ${schema}.remove_job('k2');
      `);
      await batchFailJobs(
        ctx,
        withPgClient,
        { id: "pool", nudge() {} } as unknown as WorkerPool,
        jobs.map((job) => ({
          job,
          message: "failed",
          replacementPayload: undefined,
        })),
      );
      for (const job of (await getJobs(pgPool)).slice(0, 2)) {
        expect(job).toMatchObject({
          attempts: 32767,
          locked_at: null,
          locked_by: null,
          is_available: false,
        });
      }
      expect(
        (await getJobQueues(pgPool)).every((q) => q.locked_by === null),
      ).toBe(true);
    }));

  test("a delayed failJob reply doesn't hide a lost subsequent attempt", () =>
    withPgPool(async (pgPool) => {
      const { ctx, withPgClient, pool, loseFetch } = await setup(pgPool, {
        useNodeTime: true,
      });
      await pgPool.query(`update ${schema}._private_jobs set max_attempts = 2`);
      const [job] = await pool.getJobs(null, 1);
      const reply = defer();
      await batchFailJobs(
        ctx,
        withPgClient,
        { id: "pool", nudge() {} } as unknown as WorkerPool,
        [{ job, message: "failed", replacementPayload: undefined }],
      );
      const writing = pool.release([job], reply);
      jest.advanceTimersByTime(10_000);
      await loseFetch();
      jest.advanceTimersByTime(60_000);
      await pool.flush();
      reply.resolve();
      await writing;
      expect((await getJobs(pgPool))[0]).toMatchObject({
        attempts: 1,
        locked_by: null,
        is_available: true,
      });
      expect(
        (await getJobQueues(pgPool)).every((q) => q.locked_by === null),
      ).toBe(true);
    }));

  test("a delayed or retried return cannot hide or release a later claim at the same time", () =>
    withPgPool(async (pgPool) => {
      const { pool, replies, loseFetch } = await setup(pgPool, {
        useNodeTime: true,
      });
      const first = await pool.getJobs(null, 1);
      const committed = defer();
      const reply = defer();
      replies.push(() => {
        committed.resolve();
        return reply;
      });
      const returning = pool.returnJobs(first);
      await committed;
      await loseFetch();
      jest.advanceTimersByTime(60_000);
      await pool.flush();
      jest.setSystemTime(first[0].locked_at!);
      reply.resolve();
      await returning;
      const [next] = await pool.getJobs(null, 1);
      expect(next.id).toBe(first[0].id);
      expect(next.rawLockedAt).toBe(first[0].rawLockedAt);
      await pool.returnJobs(first);
      expect((await getJobs(pgPool))[0].locked_by).toBe("pool");
      expect(
        (await getJobQueues(pgPool)).find((q) => q.queue_name === "q1")
          ?.locked_by,
      ).toBe("pool");
    }));

  test("database-timed claims survive a slow Node clock", () =>
    withPgPool(async (pgPool) => {
      jest.setSystemTime(Date.now() - 60_000);
      const { pool, loseFetch } = await setup(pgPool, {
        getJobsRecoveryDelay: 200,
      });
      await loseFetch();
      // PostgreSQL's clock also needs to advance by the recovery delay.
      await pgPool.query("select pg_sleep(0.2)");
      jest.advanceTimersByTime(200);
      await pool.flush();
      expect((await getJobs(pgPool))[0]).toMatchObject({
        attempts: 0,
        locked_by: null,
      });
    }));

  test.each([
    { start: 0, reply: 9_999 }, // Registered before the snapshot.
    { start: 1_001, reply: 10_000 }, // Locked after the cutoff.
  ])(
    "keep a slow fetch started at $start ms and received at $reply ms",
    ({ start, reply }) =>
      withPgPool(async (pgPool) => {
        const { pool, replies, loseFetch } = await setup(pgPool, {
          getJobsRecoveryDelay: 10_000,
          useNodeTime: true,
        });
        await loseFetch();

        jest.advanceTimersByTime(start);
        const lockedAt = new Date();
        replies.push(async () => {
          jest.advanceTimersByTime(reply - start);
          if (reply >= 10_000) {
            await pool.flush();
          }
        });
        expect(await pool.getJobs(null, 1)).toMatchObject([
          { priority: 2, locked_at: lockedAt },
        ]);
        pool.stop();
        jest.advanceTimersByTime(10_000 - reply);
        await pool.flush();
        expect((await getJobs(pgPool))[1].locked_at).toEqual(lockedAt);
      }),
  );

  test("a stale reply at the cutoff cannot unlock a newer claim by the same pool", () =>
    withPgPool(async (pgPool) => {
      const { pool, replies, loseFetch } = await setup(pgPool, {
        useNodeTime: true,
      });
      await loseFetch();

      // Simulate a pool configured to return timestamptz as strings.
      pgPool.on("acquire", (client) => {
        // @ts-expect-error pg.Client.setTypeParser is missing from @types/pg.
        client.setTypeParser(1184, (value: string) => value);
      });
      jest.advanceTimersByTime(5_000);
      replies.push(async () => {
        // Both claims have exactly the same timestamp, even at microsecond precision.
        const lockedAt = Date.now();
        jest.advanceTimersByTime(55_000);
        await pool.flush();
        jest.setSystemTime(lockedAt);
        const reclaimed = await pool.getJobs(null, 2);
        expect(reclaimed).toHaveLength(2);
        expect(reclaimed[0].locked_at).toBeInstanceOf(Date);
        expect(reclaimed[0].rawLockedAt).toMatch(/\.\d{6}[+-]\d{2}:\d{2}$/);
      });
      expect(await pool.getJobs(null, 1)).toMatchObject([{ priority: 3 }]);
      expect((await getJobs(pgPool))[1]).toMatchObject({
        locked_by: "pool",
        attempts: 1,
      });
    }));

  test("a fetch can conflict with a second cleanup even if cleanup loses its reply", () =>
    withPgPool(async (pgPool) => {
      const { pool, replies, loseFetch } = await setup(pgPool, {
        useNodeTime: true,
      });
      await loseFetch();
      jest.advanceTimersByTime(6_000); // Beyond the first cutoff.
      replies.push(async () => {
        jest.advanceTimersByTime(54_000);
        await pool.flush();
        await loseFetch();
        replies.push(loseReply);
        const cleanup = pool.flush();
        jest.advanceTimersByTime(60_000);
        await expect(cleanup).rejects.toThrow("lost reply");
      });
      // The original claim was for job 2. Both jobs were released.
      expect(await pool.getJobs(null, 1)).toMatchObject([{ priority: 1 }]);
      pool.stop();
      jest.advanceTimersByTime(60_000);
      await pool.flush();
    }));

  test("a fast fetch can conflict with cleanup still in progress", () =>
    withPgPool(async (pgPool) => {
      const { pool, replies, loseFetch } = await setup(pgPool, {
        useNodeTime: true,
      });
      await loseFetch();

      const cleaning = defer();
      const resume = defer();
      replies.push(() => {
        cleaning.resolve();
        return resume;
      });
      const before = Date.now();
      jest.advanceTimersByTime(60_000);
      await cleaning;
      // Simulate a clock correction while cleanup's reply is in transit.
      jest.setSystemTime(before);
      replies.push(() => {
        jest.setSystemTime(before + 60_000);
        resume.resolve();
      });
      const jobs = await pool.getJobs(null, 1);
      await pool.flush();
      expect(jobs).toMatchObject([
        { priority: 1, attempts: 1, locked_at: new Date(before + 60_000) },
      ]);
    }));

  test.each([false, true])(
    "runOnce reports the failed fetch and observes the recovery delay (local queue %s)",
    (local) =>
      withPgPool(async (pgPool) => {
        const { ctx, withPgClient, replies } = await setup(pgPool, {
          localQueue: local ? { size: 2 } : undefined,
        });
        const job1 = jest.fn(() => {});
        const failure = Object.assign(new Error("lost reply"), {
          code: "ECONNRESET",
        });
        const failed = defer<unknown>();
        const empty = jest.fn();
        const complete = jest.fn();
        ctx.events.once("worker:getJob:error", ({ error }) =>
          failed.resolve(error),
        );
        ctx.events.on("worker:getJob:empty", empty);
        ctx.events.on("localQueue:getJobs:complete", complete);
        replies.push(() => {
          throw failure;
        });
        const pool = _runTaskList(ctx, { job1 }, withPgClient, {
          continuous: false,
        });
        const rejected = expect(pool.promise).rejects.toBe(failure);
        expect(await failed).toBe(failure);
        jest.advanceTimersByTime(59_999);
        expect((await getJobs(pgPool))[0].locked_by).toBe(pool.id);
        jest.advanceTimersByTime(1);
        await rejected;
        expect(empty).not.toHaveBeenCalled();
        expect(complete).not.toHaveBeenCalled();
        expect(job1).not.toHaveBeenCalled();
        expect(
          (await getJobs(pgPool)).every((j) => !j.locked_by && !j.attempts),
        ).toBe(true);
        expect((await getJobQueues(pgPool)).every((q) => !q.locked_by)).toBe(
          true,
        );
      }),
  );

  test("a failed runOnce cleanup never replaces the fetch error or retries", () =>
    withPgPool(async (pgPool) => {
      const { ctx, withPgClient, tasks, replies } = await setup(pgPool);
      replies.push(loseReply);
      let calls = 0;
      const client = makeEnhancedWithPgClient(async (cb) => {
        if (++calls > 1) {
          throw Object.assign(new Error("offline"), { code: "ECONNREFUSED" });
        }
        return withPgClient(cb);
      });
      const pool = _runTaskList(ctx, tasks, client, { continuous: false });
      const rejected = expect(pool.promise).rejects.toThrow("lost reply");
      await sleepUntil(() => pool._shuttingDown);
      jest.advanceTimersByTime(60_000);
      await rejected;
      expect(calls).toBe(2);
    }));

  test.each([false, true])(
    "runOnce records an active task's result before releasing lost claims (failure %s)",
    (fail) =>
      withPgPool(async (pgPool) => {
        const { ctx, withPgClient, replies } = await setup(pgPool);
        const working = defer();
        const finish = defer();
        replies.push(
          () => {},
          async () => {
            await working;
            loseReply();
          },
        );
        const pool = _runTaskList(
          ctx,
          {
            async job1() {
              working.resolve();
              await finish;
              if (fail) {
                throw new Error("task failed");
              }
            },
          },
          withPgClient,
          { continuous: false, concurrency: 2 },
        );
        const rejected = expect(pool.promise).rejects.toThrow("lost reply");
        await sleepUntil(() => pool._shuttingDown);
        const locked = await getJobs(pgPool);
        jest.advanceTimersByTime(60_000);
        finish.resolve();
        await rejected;
        expect(locked.filter((j) => j.locked_by === pool.id)).toHaveLength(2);
        const jobs = await getJobs(pgPool);
        expect(jobs).toHaveLength(fail ? 5 : 4);
        expect(jobs.every((j) => !j.locked_by)).toBe(true);
        expect(jobs.filter((j) => j.attempts)).toMatchObject(
          fail ? [{ attempts: 1, last_error: "task failed" }] : [],
        );
        expect((await getJobQueues(pgPool)).every((q) => !q.locked_by)).toBe(
          true,
        );
      }),
  );

  test.each(["connect", "40001", "40P01"])(
    "skip recovery after a known %s failure",
    (failure) =>
      withPgPool(async (pgPool) => {
        const { ctx, withPgClient, tasks } = await setup(pgPool);
        let calls = 0;
        const client = makeEnhancedWithPgClient(async (cb) => {
          calls++;
          if (calls === 1 && failure === "connect") {
            throw Object.assign(new Error("offline"), { code: "ECONNREFUSED" });
          }
          return withPgClient(cb);
        });
        if (failure !== "connect") {
          await pgPool.query(`
          create function ${schema}.abort_fetch() returns trigger language plpgsql as $$
            begin raise exception 'rollback' using errcode = '${failure}'; end
          $$;
          create trigger abort_fetch before update on ${schema}._private_jobs
          for each row execute procedure ${schema}.abort_fetch();
        `);
        }
        const pool = makeJobTracker(ctx, client, tasks, {
          id: "pool",
          _active: true,
        });
        const fetch = pool.getJobs(null, 1);
        await sleepUntil(() => !!pool.paused);
        if (failure !== "connect") {
          await pgPool.query(
            `drop trigger abort_fetch on ${schema}._private_jobs`,
          );
        }
        jest.advanceTimersByTime(6000);
        expect(await fetch).toHaveLength(1);
        await pool.flush();
        expect(calls).toBe(2);
      }),
  );

  test("continuous shutdown waits out the remaining recovery delay", () =>
    withPgPool(async (pgPool) => {
      const { ctx, withPgClient, tasks, replies } = await setup(pgPool, {
        useNodeTime: true,
      });
      const failed = defer();
      ctx.events.once("worker:getJob:error", () => failed.resolve());
      replies.push(loseReply);
      const pool = _runTaskList(ctx, tasks, withPgClient, { continuous: true });
      await failed;
      const stopped = pool.gracefulShutdown();
      jest.advanceTimersByTime(59_999);
      expect((await getJobs(pgPool))[0].locked_by).toBe(pool.id);
      jest.advanceTimersByTime(1);
      await stopped;
      expect((await getJobs(pgPool))[0]).toMatchObject({
        locked_by: null,
        attempts: 0,
      });
    }));
});

test.each([-1, 0])(
  "a failed completion pauses local work until its retry succeeds (batch delay %i)",
  (completeJobBatchDelay) =>
    withPgPool(async (pgPool) => {
      await reset(pgPool, {});
      await pgPool.query(`
        select ${schema}.add_job('job1') from generate_series(1, 3)
      `);
      const ctx = processSharedOptions({
        preset: { worker: { localQueue: { size: 3 }, completeJobBatchDelay } },
      });
      const connect = makeWithPgClientFromPool(pgPool);
      const second = defer();
      const resume = defer();
      let failNext = false;
      let failed = false;
      let blocked = 0;
      const withPgClient = makeEnhancedWithPgClient(async (cb) => {
        if (failNext) {
          failNext = false;
          failed = true;
          throw Object.assign(new Error("retry me"), { code: "40001" });
        }
        if (failed) {
          blocked++;
          await resume;
        }
        return connect(cb);
      });
      let started = 0;
      const pool = _runTaskList(
        ctx,
        {
          job1() {
            started++;
            if (started === 1) {
              failNext = true;
            } else if (started === 2) {
              return second;
            }
          },
        },
        withPgClient,
        { continuous: true },
      );
      try {
        await sleepUntil(() => failed && started === 2);
        second.resolve();
        // The batcher may hold the second completion behind the first retry.
        await sleepUntil(() => blocked >= (completeJobBatchDelay < 0 ? 2 : 1));
        expect(started).toBe(2);
        resume.resolve();
        await sleepUntil(() => started === 3);
      } finally {
        second.resolve();
        resume.resolve();
        await pool.gracefulShutdown();
      }
      expect(await getJobs(pgPool)).toHaveLength(0);
    }),
);

test.each([
  { local: false, shutdown: false },
  { local: true, shutdown: false },
  { local: false, shutdown: true },
  { local: true, shutdown: true },
])(
  "pause a fetch already in flight (local queue $local, shutdown $shutdown)",
  ({ local, shutdown }) =>
    withPgPool(async (pgPool) => {
      await reset(pgPool, {});
      await pgPool.query(
        `select ${schema}.add_job('job1') from generate_series(1,2)`,
      );
      const ctx = processSharedOptions({
        preset: { worker: { localQueue: local ? { size: 1 } : undefined } },
      });
      const connect = makeWithPgClientFromPool(pgPool);
      const fetched = defer();
      const retry = defer();
      const resume = defer();
      let claims = 0;
      let failed = false;
      const withPgClient = makeEnhancedWithPgClient(async (cb) => {
        if (failed) {
          retry.resolve();
          await resume;
        }
        const result = await connect(cb);
        const { command, rows } = result as {
          command: string;
          rows: { locked_at?: Date }[];
        };
        if (!failed && command === "DELETE") {
          await fetched;
          failed = true;
          throw Object.assign(new Error("lost write reply"), { code: "40001" });
        }
        if (rows[0]?.locked_at && ++claims === 2) {
          fetched.resolve();
          await retry;
        }
        return result;
      });
      const job1 = jest.fn(() => {});
      const pool = _runTaskList(ctx, { job1 }, withPgClient, {
        continuous: true,
      });
      try {
        await retry;
        await new Promise<void>((resolve) => setImmediate(resolve));
        expect(job1).toHaveBeenCalledTimes(1);
        if (!shutdown) {
          resume.resolve();
          await sleepUntil(() => job1.mock.calls.length === 2);
        }
      } finally {
        const stopping = pool.gracefulShutdown();
        resume.resolve();
        await stopping;
      }
      if (shutdown) {
        expect(job1).toHaveBeenCalledTimes(1);
        expect(await getJobs(pgPool)).toMatchObject([
          { attempts: 0, locked_by: null },
        ]);
      }
    }),
);

test.each(["completeJob", "failJob"])(
  "report a terminal %s error during runner.stop()",
  (action) =>
    withPgPool(async (pgPool) => {
      await reset(pgPool, {});
      await pgPool.query(`
      select ${schema}.add_job('job1');
      create function ${schema}.fail_write() returns trigger language plpgsql as $$
        begin raise exception 'terminal write failure'; end
      $$;
      create trigger fail_write before delete or update on ${schema}._private_jobs
      for each row when (old.locked_at is not null) execute procedure ${schema}.fail_write();
    `);
      const running = defer();
      const finished = defer();
      const runner = await run({
        pgPool,
        noHandleSignals: true,
        taskList: {
          async job1() {
            running.resolve();
            await finished;
            if (action === "failJob") {
              throw new Error("task failed");
            }
          },
        },
      });
      const fatal = jest.fn();
      runner.events.on("pool:fatalError", fatal);
      await running;
      const stopping = runner.stop();
      finished.resolve();
      await expect(stopping).rejects.toThrow("terminal write failure");
      await expect(runner.promise).rejects.toThrow("terminal write failure");
      expect(fatal).toHaveBeenCalledWith(expect.objectContaining({ action }));
    }),
);

test.each([
  { local: false, disconnect: false },
  { local: true, disconnect: false },
  { local: false, disconnect: true },
])(
  "runOnce recovers a late commit (local queue $local, disconnect $disconnect)",
  ({ local, disconnect }) =>
    withPgPool(async (admin) => {
      await reset(admin, {});
      await admin.query(`
      select ${schema}.add_job('job1', queue_name := 'q', max_attempts := 1);
      create function ${schema}.slow_claim() returns trigger language plpgsql as $$
        begin perform pg_sleep(0.5); return new; end
      $$;
      create trigger slow_claim before update on ${schema}._private_jobs
      for each row when (new.locked_at is not null) execute procedure ${schema}.slow_claim();
    `);
      const pgPool = new pg.Pool({
        connectionString: databaseDetails!.TEST_CONNECTION_STRING,
        max: 1,
        query_timeout: disconnect ? 0 : 75,
      });
      const clients: pg.PoolClient[] = [];
      pgPool.on("connect", (client) => clients.push(client));
      const job1 = jest.fn(() => {});
      try {
        const rejected = expect(
          runOnce({
            pgPool,
            taskList: { job1 },
            preset: {
              worker: {
                getJobsRecoveryDelay: 650,
                localQueue: local ? { size: 2 } : undefined,
              },
            },
          }),
        ).rejects.toThrow(
          disconnect ? "Connection terminated" : "Query read timeout",
        );
        if (disconnect) {
          // Drop the socket while PostgreSQL is in the trigger, before commit.
          for (let i = 0; i < 100; i++) {
            const { rowCount } = await admin.query(`
              select 1 from pg_stat_activity
              where datname = current_database() and wait_event = 'PgSleep'
            `);
            if (rowCount) {
              // @ts-expect-error pg's underlying socket isn't in @types/pg.
              clients[0].connection.stream.destroy();
              break;
            }
            await sleep(10);
          }
        }
        await rejected;
        expect(clients).toHaveLength(2);
        expect(job1).not.toHaveBeenCalled();
        // Wait for any still-running UPDATE before checking the final state.
        await admin.query(`select id from ${schema}._private_jobs for update`);
        expect(await getJobs(admin)).toMatchObject([
          { locked_by: null, locked_at: null, attempts: 0 },
        ]);
        expect(await getJobQueues(admin)).toMatchObject([
          { locked_by: null, locked_at: null },
        ]);
      } finally {
        await pgPool.end();
      }
    }),
);

test("runner.stop waits for a pool already shutting down after a terminal write failure", () =>
  withPgPool(async (pgPool) => {
    await reset(pgPool, {});
    await pgPool.query(`
      select ${schema}.add_job('job1', '{"id":"first"}', priority := 1);
      select ${schema}.add_job('job1', '{"id":"second"}', priority := 2);
      create function ${schema}.fail_first() returns trigger language plpgsql as $$
        begin raise exception 'failed completion'; end
      $$;
      create trigger fail_first before delete on ${schema}._private_jobs
      for each row when (old.priority = 1) execute procedure ${schema}.fail_first();
    `);
    const second = defer();
    const finish = defer();
    const stopping = defer();
    const runner = await run({
      pgPool,
      concurrency: 2,
      noHandleSignals: true,
      taskList: {
        async job1({ id }) {
          if (id === "first") {
            return second;
          }
          second.resolve();
          await finish;
        },
      },
    });
    runner.events.once("pool:gracefulShutdown", () => stopping.resolve());
    await stopping;
    let settled = false;
    const stopped = runner.stop().finally(() => {
      settled = true;
    });
    const rejected = expect(stopped).rejects.toThrow("failed completion");
    await sleep(20);
    const premature = settled;
    finish.resolve();
    await rejected;
    await expect(runner.promise).rejects.toThrow("failed completion");
    expect(premature).toBe(false);
    expect(await getJobs(pgPool)).toMatchObject([{ priority: 1 }]);
  }));
