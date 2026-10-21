# Reliability and performance: retained development scope

## Decision

Maintain one production connector, one internal measurement tool and independent reliability tests.
The customer-preview bundle and example are removed; no release is planned by this change. Keep
production changes on the unmerged feature branch and preserve evidence as history rather than
turning every completed investigation into a supported execution workflow.

## What the recent work established

| Track | Retained result | Limit |
|---|---|---|
| Reliability | Fixed per-append deadlines, idle expiry, first-failure handling, SDK future ownership and checkpoint/replay regressions | Fake-SDK and MiniCluster tests are not outage, native retry or process-loss qualification. |
| Production performance | Request SDK flush before waiting at the full 10,000 in-flight bound; call outside the writer monitor | No larger queue, new retry, deadline extension, API or state-format change. |
| Measurement reliability | Separate Maven runtime, class-origin checks, independent row reconciliation and fixed cohort/window rates | One host, zero restarts, one writer per worker and uniform routing. |
| Failure diagnosis | Packaged safe logging, immutable first failure, separate cleanup, bounded partial export and optional restricted raw capture | Benchmark-only capture is not end-to-end production log redaction; raw retention needs separate approval. |
| Measured scale | Repeated 20K/40K requested points returned means of 19,848.02/39,695.26 rows/s | Only 25-second windows, with the benchmark-only system-memory guard disabled. Not a capacity ceiling or default-config result. |

The [high-demand investigation](high-demand-results.md) and [completed scale campaign](scale-results-2026-10-20.md)
retain detailed internal evidence. The latter reconciled 10,495,847 submitted rows across twelve trials.
Initial snapshots lagged in ten trials: durable drain and visibility must remain separate claims.

## Keep, remove, and stop carrying forward

- Keep all Java reliability coverage, including the slower manual ACK/checkpoint and replay tests.
  A focused test loop may select classes; the default full suite still includes them.
- Keep `capacity_live.py` as the only live measurement entry point, including plan, run, verify,
  diagnose, packaged smoke and capture proof. Completed verification checks outer supervisor cleanup
  and capture as well as the inner verdict; missing evidence cannot pass.
- Keep its Java runtime under `tools/connector-benchmark`, with the internal artifact name
  `connector-benchmark`. It remains in the normal test reactor but is not Maven-deployed and produces
  no release tarball. Its local runner/dependency directory is an execution detail, not a product.
- Keep `reconciliation_it.py` for its distinct small completed-checkpoint restart scenario and external
  oracle. It is not a throughput runner and its 512-row bound remains intact.
- Keep fake topology/density and explicit core/headroom controls for specific questions. No compulsory
  core-first sequence, low-rate ramp or headroom threshold gates the default Flink path.
- Remove `high_demand.py`, its account-pinned identity and expired campaign assumptions. Remove
  `capacity_campaign.py` and its fixed rate/budget/selection recipes. Their seven recipe-specific
  Python tests are removed; supervisor verification is moved and expanded, not discarded. Independent
  comparison, corruption, timing, lifecycle and resource checks remain.
- Do not build a replacement campaign framework, split the core into another module without a second
  engine, or regroup slow tests now. Canonical consumer examples can be considered separately later.
- Preserve existing release assets, saved runs and historical reports. They are not distribution inputs.

## Going forward

For a connector change, run its deterministic regressions and the normal offline suite before a new
qualification claim. For internal-tool layout/build changes, verify the runnable bundle and test-fixture
isolation without claiming new performance evidence. A new performance run needs a concrete question, explicit
approval and recorded cumulative bounds; poor throughput is a result, not a reason to relax safety.

The recorded live measurements cover default elastic at-least-once on the documented setup.
Long-duration memory/throughput stability, default-memory-guard performance, process-loss recovery,
savepoint restore/rescale, live exactly-once/stateful/NONE, rejection observability and multi-host/cloud
qualification remain limits, not automatically authorized follow-up projects.
