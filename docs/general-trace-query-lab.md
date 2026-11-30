# General trace query lab (refs #115)

Jaeger 2.23.0 all-in-one with memory storage is the initial isolated
acceptance candidate, not a production backend decision. Jaeger is Apache
2.0 licensed; its stable v3 HTTP query API accepts exact Trace IDs. We
reuse the previously validated Collector contrib 0.120.0 test fixture
version, not an approved production version. The first successful CI run recorded the image digests; subsequent runs
use those exact immutable references in the workflow. These are fixture
pins, not production image security approval. See https://www.jaegertracing.io/docs/2.23/getting-started/ and
https://www.jaegertracing.io/docs/2.23/architecture/apis/.

The alternative is a production-oriented distributed storage backend
(e.g. Tempo with object storage) and authenticated tenant query gateway.
That adds retention, tenancy and storage lifecycle decisions which are not
needed to prove the first readback. Do not conflate in-memory query with
durability or choose a second authoritative telemetry ledger.

The isolated workflow verifies the Telemetry checkout HEAD, then fetches
public Runtime source without repository credentials and verifies exact commit
823594dd54d0e1787fd0a60699edc767236f388c, reuses its official exporter and
admission test, and adds only a test harness to the temporary checkout.
The harness runs the actual Runtime workflow in the Temporal SDK test
environment with the real Activity interceptor and OTLP exporter. Query
Jaeger via /api/v3/traces/{trace_id} and verify IDs, parent, two retry
attempt attributes and absence of rejected spans and sensitive span events.
The retry failure text is synthetic and may appear in test harness logs,
but must not be stored as span content. Runtime source is not promoted
or modified in its repository.

Collector ingress is TLS with a test-only credential. The backend hop is
plaintext on the isolated Docker network and the query port is bound to
loopback, without query auth. This is a single-tenant disposable fixture.
No production credentials or data, no GenAI observation receiver, no
Ledger/Outbox writer, no migration or separate storage implementation.
Actual production image digest/security review, authenticated tenant
routing, query authorization, persistent storage, retention, backend
restart, and real cross-service trace acceptance remain open. Teardown
removes both containers, the network and temporary certificate/log files.

## Initial observed evidence

The first query lab at Telemetry head 1220c1c70ff34e2f26362f1875562369b7c7a9bb passed [Hosted CI](https://github.com/avaargsh/llm-telemetry-pipeline/actions/runs/46349102165/job/141618236818): one admitted span and two distinct retry spans with matching parent and attempt attributes. The repository-wide exact-checkout policy test failed on the second checkout action. The follow-up keeps the policy intact, verifies the local HEAD, uses a separately fetched immutable Runtime dependency, and restores canonical trigger/concurrency declarations. Exact-head acceptance must be rerun.
