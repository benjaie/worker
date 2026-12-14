import type { DbJob, WithPgClient } from "../interfaces.ts";
import type { CompiledSharedOptions } from "../lib.ts";

export async function returnJobs(
  compiledSharedOptions: CompiledSharedOptions,
  withPgClient: WithPgClient,
  poolId: string,
  jobs: ReadonlyArray<DbJob>,
  unknownBefore?: Date,
): Promise<void> {
  const {
    escapedWorkerSchema,
    workerSchema,
    resolvedPreset: {
      worker: { preparedStatements },
    },
  } = compiledSharedOptions;

  // A previous attempt of the same job may still be awaiting a write reply.
  // Match the claim, both when returning jobs and when excluding known ones.
  const claims =
    "unnest($2::bigint[], $3::timestamptz[]) as claim(id, locked_at)";
  const match = "jobs.id = claim.id and jobs.locked_at = claim.locked_at";
  const values: unknown[] = [
    poolId,
    jobs.map((job) => job.id),
    jobs.map((job) => job.locked_at),
  ];
  if (unknownBefore) {
    values.push(unknownBefore);
  }
  const withQueues =
    unknownBefore || jobs.some((job) => job.job_queue_id != null);
  const update = `\
update ${escapedWorkerSchema}._private_jobs as jobs
set
  -- remove_job and add_jobs mark cancelled jobs with the maximum smallint.
  attempts = case when attempts = 32767 then attempts else greatest(0, attempts - 1) end,
  locked_by = null,
  locked_at = null
${unknownBefore ? "" : `from ${claims}`}
where jobs.locked_by = $1::text
and ${
    unknownBefore
      ? `jobs.locked_at <= $4::timestamptz
and not exists (select from ${claims} where ${match})`
      : match
  }`;
  const text = !withQueues
    ? update
    : `\
with j as (
${update}
returning job_queue_id${unknownBefore ? "" : ", claim.locked_at"}
)
update ${escapedWorkerSchema}._private_job_queues as q
set locked_by = null, locked_at = null
from j
where q.id = j.job_queue_id and q.locked_by = $1::text
and q.locked_at ${unknownBefore ? "<= $4::timestamptz" : "= j.locked_at"}`;

  await withPgClient((client) =>
    client.query({
      text,
      values,
      name:
        preparedStatements && !unknownBefore
          ? `return_job${withQueues ? "_q" : ""}/${workerSchema}`
          : undefined,
    }),
  );
}
