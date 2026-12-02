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
import static org.assertj.core.api.Assertions.assertThat;
import com.snowflake.labs.streaming.core.testing.FakeIngestClientFactory;
import com.snowflake.labs.streaming.core.testing.FakeSnowflake;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.junit.jupiter.api.Test;
class CapacityReporterTest {
  @Test
  void capacityReporterSubmissionIsNotAnAcknowledgement() throws Exception {
    SnowflakeSinkWriterTest fixture = new SnowflakeSinkWriterTest();
    fixture.reset();
    CapacityMetrics.reset();
    CapacityMetrics reporter = new CapacityMetrics();
    UnregisteredMetricsGroup group = new UnregisteredMetricsGroup() {
      @Override
      public String getMetricIdentifier(String name) { return "writer.0." + name; }
    };
    reporter.notifyOfAddedMetric(fixture.context().metricGroup().getNumRecordsSendCounter(), "numRecordsSend", group);
    FakeIngestClientFactory.holdElasticAcks = true;
    try (SinkWriter<Long> writer = SnowflakeSinkBuilderTest.validBuilder().build("capacity-metrics").createWriter(fixture.context())) {
      writer.write(1L, null);
      assertThat(CapacityMetrics.capture("held", 1, 1, 1)).containsEntry("submitted", 1L);
      assertThat(FakeIngestClientFactory.created().get(0).getElasticChannel().ack(0)).isNotDone().isNotCancelled();
      assertThat(FakeSnowflake.channel("ELASTIC").committedRows()).isEmpty();
      FakeIngestClientFactory.created().get(0).getElasticChannel().release();
      writer.flush(true);
      reporter.notifyOfRemovedMetric(fixture.context().metricGroup().getNumRecordsSendCounter(), "numRecordsSend", group);
      assertThat(CapacityMetrics.capture("removed", 2, 1, 1)).containsEntry("submitted", 1L);
    } finally {
      CapacityMetrics.reset();
    }
  }

}
