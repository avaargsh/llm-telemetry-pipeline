# Product release acceptance

This is a release-review input, not a deployment or approval record.
Update it as part of a meaningful product convergence review. Changes
activate the additional path-filtered regression workflows listed below
on pull requests, in addition to the normal source-triggered checks.

## Current product convergence scope

Integration V3 unifies the M15 trace authorization and structural privacy
candidate, the PostgreSQL-authoritative usage ledger and immutable tariff
catalog, and the default-disabled published-cost API and scoped read-only
consumer. The source stack is preserved through a history-preserving
master-target PR (#144). Earlier integration #137 and component PRs are
evidence for their own tested revisions, not proof for a newer candidate.

For the V1.0 convergence, the master-target candidate must carry all of
#144 plus the security and production-tag corrections from #146.
Do not merge the unpatched #144 tip. See [merge baseline](../BASELINE.md)
and [merge acceptance](../ACCEPTANCE.md) for the precise starting tree and
remaining checks. The historical #144 technical review does not approve
the new candidate.

- PostgreSQL Ledger/Outbox owns accepted token usage. Kafka and ClickHouse
  support at-least-once delivery and analytics, not billing authority.
- Historical cost is an estimate with immutable tariff publication evidence,
  not an invoice. No missing-data or revoked-scope result is treated as zero.
- Existing usage API routes remain compatible. Published cost stays opt-in.
- No new production exposure, ACP/Grafana cost deployment, or production
  trace privacy claim is authorized by this release review.

## Full regression scope

Use the normal exact-head workflow set plus the seven release-review
path-filtered checks:

| Workflow | Purpose |
| --- | --- |
| general-trace-backend-query-lab | Isolated trace storage and query |
| m14-grafana-live-acceptance | Kafka/Prometheus/Grafana integration |
| m15-trace-authz-postgres | Scoped trace authorization and privacy regression |
| m11-real-collector-receiver-fault-injection | Real Collector/receiver reliability |
| m3b-kraft-recovery-repeated-evidence | Repeated KRaft recovery evidence |
| m3b-parallel-kraft-voter-recovery | Three isolated trials of simultaneous two-voter restart after quorum loss; separate from staged recovery |
| release-compose-smoke | Four release images on one disposable Compose network; live lag, durable worker-to-receiver delivery, read-only reconciliation |

The current V3 baseline expects at least the 27 workflows from #137,
including the normal Go vet/race/build and vulnerability checks. This is
a release-specific baseline, not a claim that every optional experimental
workflow runs for every release. Inspect each actual workflow and all jobs;
a skipped, missing, queued, cancelled, stale or failed run is not a pass.
If a workflow is absent, inspect its trigger and use an authorized manual
dispatch if available, verifying the exact candidate checkout. Do not use
empty commits or repeated metadata edits merely to force scheduling.

## Merge and cleanup checklist

- [ ] Record the exact candidate and master SHAs, verify the cumulative
      source ancestry and resolve any conflicts.
- [ ] Verify the complete V3 regression matrix on that candidate, including
      real PostgreSQL published CLI, HTTP Handler, default-disabled/opt-in
      Runtime and governed consumer acceptance markers; no silent skip.
- [ ] Confirm #133 effective master protection, required check contexts
      and the maintainer's explicit review policy. Keep release hold until
      these conditions are satisfied.
- [ ] Merge through the reviewed PR preserving history, with expected
      candidate SHA. Recheck master and required post-merge checks.
- [ ] Verify every superseded source head is an ancestor of master before
      closing its PR. Keep historical migrations, fault tests and evidence.
- [ ] Treat production deployment, live pre-storage privacy proof (#119),
      production reliability targets and license/provenance review (#26)
      as separate gates.

No checkbox is marked complete for the new candidate in advance.
