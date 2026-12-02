/*
 * Copyright 2026 Snowflake Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.snowflake.labs.streaming.flink;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

/** Bounded synthetic-data oracle. Never reads sink counters, channel tokens or SDK status. */
final class DeliveryVerifier {
  enum Mode { ELASTIC_AT_LEAST_ONCE, STATEFUL_AT_LEAST_ONCE, EXACTLY_ONCE, ELASTIC_NONE, STATEFUL_NONE }
  enum Verdict { PASS, FAIL, INCONCLUSIVE, OBSERVED_ONLY }

  static final List<String> EXACT_ASSUMPTIONS = List.of(
      "stable identities, source positions, serialization and appId",
      "ordered replayable source; one owner/writer per partition",
      "deterministic record-at-a-time transform",
      "retained named channels; source restored no later than committed progress");
  static final List<String> LIMITATIONS = List.of(
      "synthetic in-memory materialization, not live Snowflake table visibility",
      "no native SDK transport/retry qualification",
      "no savepoint restore, rescale or cross-account failover qualification",
      "late means first observed after the initial sample, not event-time lateness",
      "missing at final observation does not prove permanent loss",
      "NONE observations do not establish checkpoint-recovery guarantees");

  /** Immutable source truth constructed before running the sink or its serializer. */
  static final class Expected {
    final String id;
    final String partition;
    final long offset;
    final String payloadDigest;

    Expected(String id, String partition, long offset, String payload) {
      this.id = id;
      this.partition = partition;
      this.offset = offset;
      this.payloadDigest = digest(payload);
    }
  }

  static List<Expected> sourceTruth(int count) {
    if (count < 1 || count > 10_000) {
      throw new IllegalArgumentException("Synthetic source size must be 1..10000");
    }
    List<Expected> expected = new ArrayList<>();
    for (long index = 0; index < count; index++) {
      expected.add(new Expected("event-" + index, "p" + (index % 3), index / 3,
          "synthetic-value-" + index));
    }
    return Collections.unmodifiableList(expected);
  }

  /** Null samples mean unavailable evidence, not an empty destination. */
  static final class Observation {
    final List<Map<String, Object>> initial;
    final List<Map<String, Object>> materialized;
    final List<Map<String, Object>> rejected;
    final boolean quiescent;
    final boolean live;

    Observation(List<Map<String, Object>> initial, List<Map<String, Object>> materialized,
        List<Map<String, Object>> rejected, boolean quiescent) {
      this(initial, materialized, rejected, quiescent, false);
    }

    private Observation(List<Map<String, Object>> initial, List<Map<String, Object>> materialized,
        List<Map<String, Object>> rejected, boolean quiescent, boolean live) {
      this.initial = copy(initial);
      this.materialized = copy(materialized);
      this.rejected = copy(rejected);
      this.quiescent = quiescent;
      this.live = live;
    }

    static Observation liveSnapshots(List<Map<String, Object>> initial, List<Map<String, Object>> materialized) {
      return new Observation(initial, materialized, null, false, true);
    }

    private static List<Map<String, Object>> copy(List<Map<String, Object>> rows) {
      if (rows == null) {
        return null;
      }
      if (rows.size() > 30_000) {
        throw new IllegalArgumentException("Observation exceeds synthetic fixture bound");
      }
      List<Map<String, Object>> copy = new ArrayList<>();
      rows.forEach(row -> copy.add(Collections.unmodifiableMap(new HashMap<>(row))));
      return Collections.unmodifiableList(copy);
    }
  }

  static final class Result {
    final Verdict verdict;
    final Map<String, Object> summary;
    final List<String> limitations;

    Result(Verdict verdict, Map<String, Object> summary, boolean live) {
      this.verdict = verdict;
      this.summary = Collections.unmodifiableMap(summary);
      this.limitations = live ? List.of(
          "two bounded live table snapshots, not complete rejection history or service quiescence",
          "single writer and local Flink restart; no process loss, savepoint restore or rescale",
          "no retry, performance, failure-timing or exactly-once qualification",
          "late means first observed after the initial sample; missing does not prove permanent loss") : LIMITATIONS;
    }

    void write(Path path, String scenario, Map<String, Object> lifecycle,
        Map<String, Long> timeouts) throws IOException {
      if (!scenario.matches("[a-z0-9-]{1,80}")) {
        throw new IllegalArgumentException("Use a bounded synthetic scenario name");
      }
      Properties versions = new Properties();
      try (InputStream input = DeliveryVerifier.class.getResourceAsStream("/reconciliation-build.properties")) {
        if (input == null) {
          throw new IOException("Missing reconciliation build metadata");
        }
        versions.load(input);
      }
      for (String key : List.of("connector", "flink", "sdk")) {
        String value = versions.getProperty(key);
        if (value == null || value.contains("${")) {
          throw new IOException("Unresolved reconciliation version: " + key);
        }
      }
      Map<String, Object> report = new LinkedHashMap<>();
      report.put("schemaVersion", 1);
      report.put("scenario", scenario);
      report.put("versions", versions);
      report.put("java", System.getProperty("java.version"));
      report.put("verdict", verdict);
      report.put("delivery", summary);
      report.put("lifecycle", lifecycle);
      report.put("timeoutsMillis", timeouts);
      report.put("limitations", limitations);
      byte[] json = new ObjectMapper().writerWithDefaultPrettyPrinter().writeValueAsBytes(report);
      if (json.length > 16_384) {
        throw new IOException("Verdict exceeds 16 KiB bound");
      }
      Files.createDirectories(path.getParent());
      Files.write(path, json);
    }
  }

  static Result verify(List<Expected> expected, Observation observation, Mode mode,
      boolean exactAssumptionsSatisfied, boolean scenarioEvidenceComplete) {
    Map<String, Expected> truth = new LinkedHashMap<>();
    Set<String> positions = new HashSet<>();
    if (expected.isEmpty() || expected.size() > 10_000) {
      throw new IllegalArgumentException("Expected source must be bounded and nonempty");
    }
    for (Expected event : expected) {
      if (truth.put(event.id, event) != null || !positions.add(event.partition + ":" + event.offset)) {
        throw new IllegalArgumentException("Ambiguous source truth");
      }
    }
    Map<String, Long> occurrences = new HashMap<>();
    Set<String> validIds = new HashSet<>();
    long unexpected = 0;
    long mismatches = 0;
    for (Map<String, Object> row : orEmpty(observation.materialized)) {
      Object id = row.get("EVENT_ID");
      Expected event = truth.get(id);
      if (event == null) {
        unexpected++;
        continue;
      }
      occurrences.merge(event.id, 1L, Long::sum);
      if (!matches(event, row)) {
        mismatches++;
      } else {
        validIds.add(event.id);
      }
    }
    long duplicates = occurrences.values().stream().mapToLong(count -> count - 1).sum();
    Set<String> missing = new HashSet<>(truth.keySet());
    missing.removeAll(occurrences.keySet());
    Set<String> initiallySeen = matchingIds(truth, observation.initial);
    Set<String> late = new HashSet<>(validIds);
    late.removeAll(initiallySeen);
    Set<String> knownRejected = matchingIds(truth, observation.rejected);
    Set<String> rejectedMissing = new HashSet<>(knownRejected);
    rejectedMissing.retainAll(missing);

    Map<String, Map<String, Long>> partitions = new TreeMap<>();
    for (Expected event : expected) {
      Map<String, Long> progress = partitions.computeIfAbsent(event.partition,
          ignored -> new LinkedHashMap<>(Map.of("expected", 0L, "matched", 0L,
              "fromInclusive", event.offset, "toInclusive", event.offset)));
      progress.merge("expected", 1L, Long::sum);
      progress.merge("fromInclusive", event.offset, Math::min);
      progress.merge("toInclusive", event.offset, Math::max);
      if (validIds.contains(event.id)) {
        progress.merge("matched", 1L, Long::sum);
      }
    }
    if (partitions.size() > 16) {
      throw new IllegalArgumentException("Too many synthetic partitions");
    }
    for (Map.Entry<String, Map<String, Long>> partition : partitions.entrySet()) {
      Map<String, Long> progress = partition.getValue();
      long contiguous = progress.get("fromInclusive") - 1;
      long maxMatched = contiguous;
      List<Expected> ordered = new ArrayList<>();
      expected.stream().filter(event -> event.partition.equals(partition.getKey())).forEach(ordered::add);
      ordered.sort(java.util.Comparator.comparingLong(event -> event.offset));
      boolean gap = false;
      for (Expected event : ordered) {
        if (validIds.contains(event.id)) {
          maxMatched = event.offset;
          if (!gap) {
            contiguous = event.offset;
          }
        } else {
          gap = true;
        }
      }
      progress.put("matchedThroughSourceOffset", observation.materialized == null ? null : contiguous);
      progress.put("maxMatchedSourceOffset", observation.materialized == null ? null : maxMatched);
      if (observation.materialized == null) {
        progress.put("matched", null);
      }
    }
    boolean complete = observation.initial != null && observation.materialized != null
        && observation.rejected != null && observation.quiescent && scenarioEvidenceComplete
        && (mode != Mode.EXACTLY_ONCE || exactAssumptionsSatisfied);
    boolean damaged = unexpected > 0 || mismatches > 0
        || (mode == Mode.EXACTLY_ONCE && duplicates > 0)
        || (observation.materialized != null && !missing.isEmpty());
    Verdict verdict = damaged ? Verdict.FAIL : !complete ? Verdict.INCONCLUSIVE
        : (mode == Mode.ELASTIC_NONE || mode == Mode.STATEFUL_NONE)
            ? Verdict.OBSERVED_ONLY : Verdict.PASS;
    Map<String, Object> summary = new LinkedHashMap<>();
    summary.put("mode", mode);
    summary.put("expectedEvents", expected.size());
    summary.put("observedRows", observation.materialized == null ? null : observation.materialized.size());
    summary.put("matchedEvents", observation.materialized == null ? null : validIds.size());
    summary.put("missingEvents", observation.materialized == null ? null : missing.size());
    summary.put("unexpectedRows", observation.materialized == null ? null : unexpected);
    summary.put("duplicateRows", observation.materialized == null ? null : duplicates);
    summary.put("payloadOrPositionMismatches", observation.materialized == null ? null : mismatches);
    summary.put("lateEvents", observation.initial == null || observation.materialized == null ? null : late.size());
    summary.put("knownRejectedEvents", observation.rejected == null ? null : knownRejected.size());
    summary.put("missingKnownRejected", observation.rejected == null || observation.materialized == null
        ? null : rejectedMissing.size());
    summary.put("missingUnexplained", observation.materialized == null ? null : missing.size() - rejectedMissing.size());
    summary.put("quiescent", observation.quiescent);
    summary.put("scenarioEvidenceComplete", scenarioEvidenceComplete);
    summary.put("exactAssumptions", mode == Mode.EXACTLY_ONCE && exactAssumptionsSatisfied
        ? EXACT_ASSUMPTIONS : List.of());
    summary.put("rejectionEvidence", observation.rejected == null ? "UNKNOWN" : "EXACT_FAKE_ROWS");
    summary.put("observationEvidence", observation.live ? "LIVE_TABLE_SNAPSHOTS" : "FAKE_ROWS");
    summary.put("partitions", partitions);
    return new Result(verdict, summary, observation.live);
  }

  private static List<Map<String, Object>> orEmpty(List<Map<String, Object>> rows) {
    return rows == null ? List.of() : rows;
  }

  private static Set<String> matchingIds(Map<String, Expected> truth, List<Map<String, Object>> rows) {
    Set<String> ids = new HashSet<>();
    for (Map<String, Object> row : orEmpty(rows)) {
      Expected event = truth.get(row.get("EVENT_ID"));
      if (event != null && matches(event, row)) {
        ids.add(event.id);
      }
    }
    return ids;
  }

  private static boolean matches(Expected event, Map<String, Object> row) {
    return Objects.equals(event.partition, row.get("SOURCE_PARTITION"))
        && Objects.equals(event.offset, row.get("SOURCE_OFFSET"))
        && row.get("PAYLOAD") instanceof String
        && event.payloadDigest.equals(digest((String) row.get("PAYLOAD")));
  }

  private static String digest(String value) {
    try {
      byte[] hash = MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));
      return java.util.Base64.getEncoder().encodeToString(hash);
    } catch (NoSuchAlgorithmException error) {
      throw new AssertionError(error);
    }
  }
}
