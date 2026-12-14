---
"graphile-worker": patch
---

If a fetch loses its reply, release the affected jobs and named queues after
`worker.getJobsRecoveryDelay` (default 60 seconds). Refund the attempt unless
`attempts` is `32767`, now reserved for cancelled and superseded jobs. Pause new
work during database retries and retry aborted connections on Windows. If a job
completion or failure cannot be saved during shutdown, both `runner.stop()` and
`runner.promise` now reject.

If fetching jobs fails, `runOnce` finishes active tasks and releases the pool's
remaining job and queue locks before rejecting with the fetch error.
