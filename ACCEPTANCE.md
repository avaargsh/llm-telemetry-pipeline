# V1.0 merge acceptance

Use the [release checklist](docs/release-acceptance.md) for the final
master-target commit. Evidence below belongs to its recorded SHA, not
to any later documentation or branch update.

| Gate | Evidence on #146 `e3481aa` / remaining action |
| --- | --- |
| Go vulnerability scan | [Executed and passed](https://github.com/avaargsh/llm-telemetry-pipeline/actions/runs/48763532948). Repeat on final HEAD. |
| Go vet/race/build and four Docker image builds | [Executed and passed](https://github.com/avaargsh/llm-telemetry-pipeline/actions/runs/48763532975/job/149909294232). The CI step title says “both”; its workflow invokes all four builds. Four builds do not constitute full Compose smoke. |
| Kafka→ClickHouse and three-broker KRaft | [Ingestion cases executed](https://github.com/avaargsh/llm-telemetry-pipeline/actions/runs/48763533332); [three-broker matrix executed](https://github.com/avaargsh/llm-telemetry-pipeline/actions/runs/48763533247/job/149909294314). The separate repeated KRaft recovery and parallel voter-recovery workflows remain unverified on this HEAD. |
| Real Collector, PostgreSQL and scoped trace pilots | [Receiver and separate database](https://github.com/avaargsh/llm-telemetry-pipeline/actions/runs/48763532964/job/149909293063); [Envoy/Collector/Tempo scope pilots](https://github.com/avaargsh/llm-telemetry-pipeline/actions/runs/48763533462/job/149909294982). The general trace-query backend lab remains separate. |
| Remaining integration | On final HEAD verify full disposable Compose smoke, Grafana-live, repeated KRaft recovery, parallel voter recovery, general trace backend query, and the complete release checklist including governed cost consumption. Local native-process checks do not replace Compose network and container-failure coverage. |
| Governance | Independent approval, effective master protection and ordinary GitHub write permission must be confirmed; this document does not mark any of them as satisfied. Never substitute a previous HEAD, skipped job, or missing workflow for evidence. |

This does not authorize a production deployment, a release tag, a
post-merge PR closure, or a production billing/privacy claim.
