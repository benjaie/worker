---
title: "Local queue"
sidebar_position: 121
---

If your workers finish jobs quickly enough that fetching the next job from
Postgres limits throughput, try enabling the local queue. Each pool fetches and
locks a batch of jobs and hands them to workers as they become free. This lets
several workers start their next job from a single database fetch.

Consider what happens with two pools. If the first pool claims a batch just
before the second becomes idle, the second pool cannot help with those jobs. The
first pool also finishes handing out its batch before looking for newly arrived,
higher-priority work. If tasks take tens of seconds or urgent jobs need to start
promptly, leaving the local queue disabled is a good starting point.

## Try it with your workload

Keep your existing concurrency and start with a batch size one larger. For
example, a busy pool with 24 workers can give each worker a job and have one
ready for the first worker to finish.

```ts title="graphile.config.ts"
import { WorkerPreset } from "graphile-worker";

export default {
  extends: [WorkerPreset],
  worker: {
    concurrentJobs: 24,
    localQueue: { size: 25 },
  },
} satisfies GraphileConfig.Preset;
```

Run a representative workload with and without the local queue. Compare jobs
completed per second and job-fetch queries per second. Also compare how long
ready jobs wait to start, particularly your highest-priority jobs. Include a
burst followed by a quiet period if that's how work arrives in production.

## Tune from what you observe

- **Full batches and a growing backlog.** If workers are busy and fetching still
  limits throughput, try a larger batch. Keep it if throughput improves and the
  wait for urgent jobs stays acceptable.
- **Jobs waiting while another pool is idle.** Try a smaller batch so each pool
  claims less work in advance. If task durations vary widely, a shorter TTL can
  also let another pool pick up jobs left waiting behind a slow task. TTL
  applies to jobs still waiting in a live pool. After a process crash, those
  locks follow the usual
  [crash recovery process](/docs/error-handling#instantaneous-exit).
- **Many empty fetches across mostly idle pools.** When jobs trickle in, several
  pools can query Postgres for the same job. Try a refetch delay if those
  queries are a significant part of your database load. Check how long the first
  job after a quiet period takes to start before increasing the delay.

To monitor a pool, listen for [worker events](/docs/worker-events) such as
`localQueue:getJobs:complete` for batch sizes, `localQueue:returnJobs` for
unclaimed jobs, and `localQueue:refetchDelay:abort` for delays cut short. For
option defaults and limits, see the
[configuration reference](/docs/config#workerlocalqueue). For benchmarks and
completion and failure batching, see [Performance](/docs/performance#batching).
