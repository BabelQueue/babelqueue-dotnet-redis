# Changelog

All notable changes to `BabelQueue.Redis` are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and
this package adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
The envelope wire format is versioned separately by `meta.schema_version`
(currently **1**) — see the contract at [babelqueue.com](https://babelqueue.com).

## [Unreleased]

## [1.6.1] - 2026-12-29

Metadata only: no source, behaviour, dependency or wire change (`schema_version` stays 1).

### Changed

- Package description and tags, and the README opening, now use the canonical BabelQueue definition.
- **Conformance suite 1.14.0.** The vendored suite moves from 1.13.0 to 1.14.0 and the runner implements its additions: the `retry` op with the `processing_json` / `ready_json` / `raw_json` expectations (block `redis_layout.legacy_retry_delay`, 12 cases: a handler failure below the cap is counted and re-armed with the first positive of `ReleaseDelay`, `RetryBackoff` and `RetryAfter`, or released at once when none is) and the `notify: 0` expectation on the 14 `pcall_poison` cases. The package already behaved this way, so no source change: the run is 92 pass, 3 skip (the `fail` unknown-URN rows, ADR-0044: the consumer has no strategy option). Test-only change; nothing on the wire changes.

## [1.6.0] - 2026-12-08

### Fixed

- **A lone UTF-16 surrogate escape anywhere in a body is poison and no longer crashes the consumer (ADR-0045).** A body with an unpaired surrogate escape (`"\ud800"`) in any string or member name, wherever it sits (`data`, `job`, `trace_id`, `meta`, an unknown or forbidden member such as `timestamp`, a `urn` alias next to a `job`, inside a nested array), is poison. Where `EnvelopeCodec.Decode` reads the string it threw an `InvalidOperationException` that `RedisConsumer.HandleAsync` did not catch: `PollAsync` / `RunAsync` died, the message stayed on `:processing` and the next start recovered and crashed on it again. Where Decode does not read it (an unknown or forbidden member, a `urn` next to a `job`) the body was handed to the handler. The consumer now also asks the core `BodyVerdict` (which reads every string and member name) for a body Decode accepted. Poison on both layouts: the handler is never called, `OnError` is told, and the body is dead-lettered unchanged in the ADR-0035 wrapper (`raw` is the body text, no `raw_encoding`, `dead_letter.reason: "poison"`), also with `DeadLetterEnabled = false` (a poison element is dead-lettered in every configuration, ADR-0037 decision 5). The zset reserve's `meta.schema_version` read no longer throws on such an element either. The loop continues with the next message. A valid surrogate pair is still delivered. Nothing changes on the wire (`schema_version` stays `1`); no new `BabelQueue.Core` requirement (`BodyVerdict` ships in 1.14.0).

### Changed

- **Bodies the contract classifies as poison are now poison (behaviour change, hence a MINOR).** Besides the lone surrogate rule above, the consumer now applies the core `BodyVerdict` (the `identity_verdict` rules of ADR-0036 decision 4, locked by the conformance suite) to every body `EnvelopeCodec.Decode` accepts. A body that used to reach the handler but that the contract calls poison is now poison and takes the poison route: the handler is never called and the body is dead-lettered unchanged (spliced byte for byte, or wrapped when it has a top-level `dead_letter` member; ADR-0035), also with `DeadLetterEnabled = false` (ADR-0037 decision 5). Concretely: a known member of the wrong JSON type (`attempts` as a string or a non-integer number, `"1"` or `1.0`; `meta.created_at` as a string such as an ISO date; `meta.queue` as a number; `dead_letter` that is not an object or `dead_letter.failed_at` that is not an integer), a number in `data` that is not a finite double (`1e400`), and a repeated known member with a wrongly typed occurrence (`"trace_id":5` before `"trace_id":"t"`). A producer that writes these members loosely will find its messages in the dead-letter path after the upgrade instead of in the handler; fix the producer. The Kafka transport already behaved this way.

## [1.5.0] - 2026-12-05

Implements ADR-0044 (the DLQ-off fate) for the Redis consumer. The envelope stays at `schema_version: 1`; nothing changes on the wire and no new `BabelQueue.Core` requirement.

### Added

- **`RedisConsumerOptions.MaxTries`** (default 3, the total number of deliveries; below 1 is an `ArgumentOutOfRangeException`). A handler that keeps throwing is no longer retried without end: the delivery that reaches the cap is dead-lettered with `dead_letter.reason: "failed"` (the record carries the counted `attempts`, `error` and `exception`; the `DeadLetterObserver` is told `failed`). The count is the stored `attempts` + 1 in both layouts (the zset reserve script already adds it; on the legacy layout a failed delivery returns with `attempts` raised by one, see Changed).
- **`RedisConsumerOptions.DeadLetterEnabled`** (default `true`, behaviour unchanged). With `false` an exhausted message (`reason=exhausted`) and an unmapped URN with no `OnUnknownUrn` hook (`reason=dead_letter_disabled`, the fixed `dead_letter` strategy) are a **terminal drop**: the reservation is acked through the gated script, nothing is written to the DLQ and exactly one warning (`BabelQueue: terminal drop, the dead-letter queue is off: reason=... meta_id=... trace_id=... queue=... attempts=...`) goes to `OnWarning`, or to standard error when no hook is set, so a drop is never silent. A reservation that had already expired is not dropped (only `reservation expired` is reported). A poison element is still dead-lettered in every configuration (ADR-0037 decision 5).

### Changed

- **Legacy layout: a failed delivery is counted and delayed (re-armed).** A handler failure below `MaxTries` re-arms the reservation in place (new `LegacyRearm` script, behind the same gate as ack/release/DLQ): the held element becomes the body carrying `attempts + 1` (every other key kept byte for byte, the `traceparent` header frame kept) under a new token and a new deadline `floor(now) + delay`, so the sweep returns it after the delay and a transient error no longer uses up its tries within milliseconds. `delay` is the first **positive** of `ReleaseDelay`, the new optional `RetryBackoff` (`RetryBackoffPolicy`, `d(n)` for the counted attempt; a backoff that yields 0 is skipped, not taken as "no wait") and `RetryAfter`, measured from the failure, not from the reserve. `Leave` and `RedisFailureAction.Release` behave the same here; with no positive delay at all (`RetryAfter` null or zero, no `ReleaseDelay`, no or zero backoff) the `attempts + 1` body goes straight back on the ready list, so nothing is parked on `+inf` and nothing is returned unchanged. An explicit `release(delay=0)` (conformance `legacy_release_gate`) still returns the element to ready at once. A crashed worker's reservation is still recovered byte for byte with no increment (the sweep is unchanged). A handler that throws therefore sees `attempts` 0, 1, 2 on redelivery instead of 0 every time. The zset layout: `Leave` still waits for `RetryAfter`; `Release` now also honours `RetryBackoff` when `ReleaseDelay` is zero.
- **`RedisConsumerOptions.RetryBackoff`** (`BabelQueue.RetryBackoffPolicy?`, default `null` = none), and `ReleaseDelay` now applies to the legacy layout too (re-arm delay).
- XML docs of `RedisFailureAction`, `OnError`, `DeadLetterObserver` (now also told `failed`) and `ReleaseDelay` describe the new behaviour.
- Vendored conformance suite updated to v1.13.0 (new blocks `redis_layout.dlq_disabled` and `legacy_dlq_disabled`, driven through a new `terminal` op that runs the real consumer path with the DLQ off; the `fail` row of each is reported as `skip` citing ADR-0044, this consumer having no unknown-URN strategy option). CI pins `BQ_CONFORMANCE_VERSION` 1.13.0 (`fetch.sh` is unchanged, so `BQ_FETCH_SH_SHA256` stays).

## [1.4.1] - 2026-12-05

### Fixed

- **Zset layout: a body whose `meta.schema_version` is not `1` is poison at reservation** (error-handling section 7, message-envelope section 8 rule 2). An element with an explicit unsupported version, a `meta` without `schema_version`, a `null` one, or no `meta` at all used to be reported as delivered by the reserve step; it is now classified as poison, dead-lettered raw (ADR-0035 record, `reason: poison`) in every configuration, and never reaches a handler or `OnError`. The reserve Lua is unchanged (it still decodes and re-encodes with `attempts + 1`). A body that carries `schema_version: 1` but is otherwise non-conformant still takes the existing rejected-envelope path. No wire change (`schema_version: 1`); no new `BabelQueue.Core` requirement.

### Changed

- Vendored conformance suite updated to v1.12.0 (the four `redis_layout` `reserve` poison cases `schema-version-2-is-poison`, `schema-version-missing-is-poison`, `schema-version-null-is-poison` and `meta-missing-is-poison` are new; the `redis_layout.dlq_key` (zset) and `legacy_dlq_key` (legacy) blocks, ADR-0043, are new too and this package's runner asserts both; the other additions are scoped to other bindings). CI pins `BQ_CONFORMANCE_VERSION` 1.12.0 (`fetch.sh` is unchanged, so `BQ_FETCH_SH_SHA256` stays).

## [1.4.0] - 2026-11-11

### Added

- **`RedisPublisher.PublishEnvelopeAsync(envelope, headers, ...)`.** Sends an already-built `Envelope` exactly as given, with the bare / framed value and the optional out-of-band `headers`, and returns `meta.id`. Use it as the `send` callback of `Telemetry.PublishAsync(..., headers, env => publisher.PublishEnvelopeAsync(env, headers), queue)`: the producer span's `messaging.message.id` was the `meta.id` of the envelope `Telemetry` built, while `PublishWithHeadersAsync(urn, data, ...)` rebuilt a different one, so the span id never matched the wire. Now it does. `PublishWithHeadersAsync` and `PublishAsync` delegate to it; their behaviour is unchanged. Envelope unchanged (`schema_version` stays `1`); no new `BabelQueue.Core` requirement.

## [1.3.0] - 2026-11-03

### Added

- **Dead-letter observer (ADR-0039 section 5.1).** New `RedisConsumerOptions.DeadLetterObserver` (`BabelQueue.IDeadLetterObserver`
  from `BabelQueue.Core`, e.g. `MetricsDeadLetterObserver`, which counts `babelqueue.dlq.messages`). It is called once per
  element the consumer **moved** to the dead-letter list, after the move is confirmed: a poison element or non-conformant
  envelope (`reason` `poison`) and an unmapped URN with no `OnUnknownUrn` hook (`unknown_urn`, `Queue` = `meta.queue`).
  `DeadLetterQueue` is the dead-letter list key. It is not called when the reservation had already expired (nothing is
  written). An exception the observer throws is caught and logged and never changes the settle outcome. `null` (the default)
  changes nothing. Needs a `BabelQueue.Core` release that ships `IDeadLetterObserver`; no wire change (`schema_version: 1`).

### Changed

- `BabelQueue.Core` dependency raised from `1.13.0` to `1.14.0` (`IDeadLetterObserver`).

## [1.2.0] - 2026-10-24

### Added

- **Zset layout (opt-in):** `RedisLayout.Zset` on `RedisConsumerOptions.Layout` / `RedisPublisherOptions.Layout` speaks Laravel's sorted-set queue (`queues:<name>`, `:delayed`, `:reserved`, `:notify`) with Laravel's Lua pop / release / migrate scripts (ADR-0033 §1). Options: `KeyPrefix`, `RetryAfter`, `MigrationBatchSize`. `RedisPublisher.PublishDelayedAsync` (zset only) parks a message on `:delayed`.
- `RedisConsumerOptions.OnHandlerFailure` (`RedisFailureAction.Leave` | `Release`) and `ReleaseDelay`: opt-in immediate release of a message whose handler threw (default `Leave`, behaviour unchanged).
- Legacy layout: a deadline sweep (`<queue>:processing:deadlines`) returns an expired reservation to the ready list byte for byte, so a crashed worker's message is no longer stranded. The default `:processing` mode and `ProcessingSuffix` are unchanged.
- CI runs a `redis:7` service with `BQ_REQUIRE_REDIS=1` (the `redis_layout` behavioural cases and the Lua integration tests must not skip) in `ci.yml` and `release.yml`.

### Fixed
- **Invalid UTF-8 is poison in both Redis layouts (broker-bindings section 1.1).** A stored value (or zset `:reserved` member) that is not valid UTF-8 is dead-lettered on first delivery as the ADR-0035 `raw`/`raw_encoding: "base64"` wrapper, even when the codec or `cjson` could decode it: it is never handed to a handler and never retried, released or re-published, and the exact stored bytes are used for the settle script, so no byte is rewritten.

- The Redis poison dead-letter element is now the ADR-0035 record (raw splice, or the `raw`/`raw_encoding` wrapper) carrying a `dead_letter` block, instead of the bare element (broker-bindings section 1). Uses an internal `PoisonRecord` copy (KEEP IN SYNC with `BabelQueue.Core`) until the dependency is bumped.
- An unmapped URN with no `OnUnknownUrn` hook, or an envelope that fails `Accepts`, was never settled: it lapsed after `RetryAfter` and redelivered forever (zset `attempts` grew unbounded). It is now reported to `OnError` and dead-lettered through the same gated, atomic script as a poison element, in both layouts. An unknown URN gets an annotated record (`dead_letter.reason = "unknown_urn"`, `original_queue`, `attempts`, `lang: "dotnet"`; the legacy header frame is kept); a non-conformant envelope is written byte for byte. The `OnUnknownUrn` hook still acks without a DLQ write. The poison DLQ record format is unchanged.
- `RedisConsumerOptions.IdleDelay` is clamped to 1 s (`RedisConsumerOptions.MaxIdleDelay`), the ADR-0033 section 10 cap; negative values become zero.
- The conformance test project did not copy `conformance/CONFORMANCE_VERSION` to its output directory, so the live `results.json` run (`RedisConformanceSuite`) would have thrown `FileNotFoundException` on a runner with Redis.
- `release.yml` now writes `results.json` (`BQ_CONFORMANCE_RESULTS`) and attaches it to the GitHub release (ADR-0032).

### Docs

- README: documents the unknown-URN / non-conformant dead-letter behaviour above.

- README: zset reservations are keyed by the job body, so byte-identical elements (notably identical poison copies handled concurrently) share one `:reserved` member and only one reaches the DLQ (ADR-0033 §12 contract limit, broker-bindings §1.7).

### Tests

- Unit tests (both layouts): unknown URN and `Accepts == false` write the DLQ record via the gated script and never ack; legacy header frame preserved; the `OnUnknownUrn` hook acks without a DLQ write; an expired reservation warns instead of writing; custom `DeadLetterKey` honoured.
- Live tests: late ack leaves the redelivered copy alone and the third worker cleans up; identical zset copies collapse into one reservation member (asserted outside the handler, `OnError` empty); identical poison copies: only one DLQ move wins; a `RetryAfter = null` consumer still sweeps a foreign expired member and then reserves it (broker-bindings section 1.7); null-mode acks raise no `OnWarning`; the release test compares against a literal expected body (not `RedisReleaseBody.Build`).

### Limits

- On the zset layout the `__bq_frame` key is forbidden, so header frames are dropped and `traceparent` is not carried (ADR-0033 §5). On Redis Cluster the queue name needs a hash tag (`{orders}`).

### Changed

- Vendored conformance suite updated to v1.6.0; CI pins the `fetch.sh` it downloads by sha256 (`BQ_FETCH_SH_SHA256`).

## [1.1.0] - 2026-06-21

### Added
- **OTel `traceparent` propagation (ADR-0028).** `RedisPublisher.PublishWithHeadersAsync(urn, data,
  headers, traceId)` carries an out-of-band header carrier (e.g. a W3C `traceparent` from
  `Telemetry.PublishAsync(…, headers, …)`) in a transport-owned `__bq_frame` JSON frame
  (`{"__bq_frame":1,"headers":{…},"body":"<raw wire envelope>"}`) that wraps the **bare** envelope
  beside it (GR-1), byte-compatible with the Go/PHP frame. `RPUSH` stores the frame, so the stored
  value **is** the `LREM` ack handle and the reliable-queue semantics are untouched. Framing is
  **opt-in and backward compatible**: a header-less publish stores the bare envelope byte-for-byte,
  and `RedisConsumer` unframes a reserved value to `(body, headers)` — a bare value (older or
  cross-version publisher) still consumes with no headers. The `BabelHandler` delegate now also
  receives the out-of-band `headers` (hand them to `Telemetry.Wrap(handler, headers)` so a consumer
  span becomes a true child of the producer span); with no `traceparent` it falls back to the v0.1
  `trace_id` mapping (no regression).

### Changed
- Require `BabelQueue.Core 1.4.0` (the header-carrier seam version).
- `BabelHandler` gains a fourth parameter, `IReadOnlyDictionary<string,string> headers` (the
  out-of-band transport headers; empty when none) — register handlers as
  `(envelope, rawBody, headers, ct) => …`.

## [1.0.0] - 2026-06-14

### Added
- Initial release. A Redis transport on `BabelQueue.Core` + StackExchange.Redis,
  implementing the broker-bindings §1 reliable-queue list pattern: `RedisPublisher`
  (canonical-envelope `RPUSH` — the list element is the envelope JSON byte-for-byte,
  with no wrapping and no native-metadata projection, since Redis lists carry no
  headers) and `RedisConsumer` (reserve by `LMOVE <queue> <queue>:processing LEFT RIGHT`
  → URN-routed `BabelHandler`s → ack by `LREM`; a throwing handler leaves the element
  reserved on the processing list for at-least-once retry; `OnError`/`OnUnknownUrn`
  hooks; configurable processing suffix / batch size / idle delay). A `.NET-owned`
  reliable queue — full parity with Laravel's reserved-sorted-set reservation on a
  *shared* Redis queue is a separate task (broker-bindings §1.4). `net8.0`, Roslyn
  analyzers (latest-recommended, warnings-as-errors); 21 xUnit tests (incl. the
  cross-SDK Redis binding payload-identity conformance) run with a Moq-mocked
  `IDatabase` (no Redis, no network). The envelope is unchanged
  (`schema_version: 1`); Redis support is purely additive.

[Unreleased]: https://github.com/BabelQueue/babelqueue-dotnet-redis/compare/v1.1.0...HEAD
[1.1.0]: https://github.com/BabelQueue/babelqueue-dotnet-redis/compare/v1.0.0...v1.1.0
[1.0.0]: https://github.com/BabelQueue/babelqueue-dotnet-redis/releases/tag/v1.0.0
