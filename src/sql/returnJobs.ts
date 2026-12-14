import type { DbJob, WithPgClient } from "../interfaces.ts";
import type { CompiledSharedOptions } from "../lib.ts";

export async function returnJobs(
  compiledSharedOptions: CompiledSharedOptions,
  withPgClient: WithPgClient,
  poolId: string,
  jobs: ReadonlyArray<DbJob> | "all",
  unknownBefore?: Date,
): Promise<void> {
  const {
    escapedWorkerSchema,
    workerSchema,
    resolvedPreset: {
      worker: { preparedStatements },
    },
  } = compiledSharedOptions;

  const update = `\
update ${escapedWorkerSchema}._private_jobs as jobs
set
  -- remove_job and add_jobs mark cancelled jobs with the maximum smallint.
  attempts = case when attempts = 32767 then attempts else greatest(0, attempts - 1) end,
  locked_by = null,
  locked_at = null
`;
  // Once a failed runOnce has drained, all remaining locks are abandoned.
  if (jobs === "all") {
    await withPgClient((client) =>
      client.query({
        text: `with j as (
${update}
where jobs.locked_by = $1::text
)
update ${escapedWorkerSchema}._private_job_queues
set locked_by = null, locked_at = null
where locked_by = $1::text`,
        values: [poolId],
      }),
    );
    return;
  }

  // Two claims can have the same timestamp. Check the acquiring transaction
  // too, allowing for the two operations that update a locked job in place:
  // cancellation sets attempts to 32767 and unsafe_dedupe bumps revision.
  const claims = `unnest($2::bigint[], $3::timestamptz[], $4::xid[], $5::int[])
  as claim(id, locked_at, xid, revision)`;
  const match = `jobs.id = claim.id and jobs.locked_at = claim.locked_at
and (jobs.xmin = claim.xid or jobs.attempts = 32767 or jobs.revision > claim.revision)`;
  const values: unknown[] = [
    poolId,
    jobs.map((job) => job.id),
    jobs.map((job) => job.rawLockedAt ?? job.locked_at?.toISOString()),
    jobs.map((job) => job.claimXid),
    jobs.map((job) => job.revision),
  ];
  if (unknownBefore) {
    values.push(unknownBefore.toISOString());
  }
  const withQueues =
    unknownBefore || jobs.some((job) => job.job_queue_id != null);
  const filtered = `${update}
${unknownBefore ? "" : `from ${claims}`}
where jobs.locked_by = $1::text
and ${
    unknownBefore
      ? `jobs.locked_at <= $6::timestamptz
and not exists (select from ${claims} where ${match})`
      : match
  }`;
  const text = !withQueues
    ? filtered
    : `\
with j as (
${filtered}
returning job_queue_id${unknownBefore ? "" : ", claim.locked_at"}
)
update ${escapedWorkerSchema}._private_job_queues as q
set locked_by = null, locked_at = null
from j
where q.id = j.job_queue_id and q.locked_by = $1::text
and q.locked_at ${unknownBefore ? "<= $6::timestamptz" : "= j.locked_at"}`;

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
