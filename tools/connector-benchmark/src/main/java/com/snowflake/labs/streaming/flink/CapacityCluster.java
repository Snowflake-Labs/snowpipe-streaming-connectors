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

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.JobID;
import org.apache.flink.client.program.rest.RestClusterClient;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.execution.CheckpointType;
import org.apache.flink.runtime.entrypoint.StandaloneSessionClusterEntrypoint;
import org.apache.flink.runtime.jobmaster.JobResult;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.streaming.api.graph.StreamGraph;

/** Two explicit local execution backends; neither connects to Snowflake. */
final class CapacityCluster {
  private final MiniCluster mini;
  private final StandaloneSessionClusterEntrypoint manager;
  private RestClusterClient<String> client;
  private final Configuration settings;

  CapacityCluster(Configuration settings, CapacityConfig config) {
    this.settings = settings;
    if (CapacityProcess.coordinator()) {
      settings.setString("jobmanager.rpc.address", "manager");
      settings.setString("jobmanager.rpc.port", "6123");
      settings.setString("jobmanager.bind-host", "0.0.0.0");
      settings.setString("rest.address", "manager");
      settings.setString("rest.bind-address", "0.0.0.0");
      settings.setString("rest.port", "8081");
      settings.setString("blob.server.port", "6124");
      settings.setString("jobmanager.memory.process.size", "1024m");
      manager = new StandaloneSessionClusterEntrypoint(settings);
      mini = null;
    } else {
      mini = new MiniCluster(new MiniClusterConfiguration.Builder().setConfiguration(settings)
          .setNumTaskManagers(config.workers).setNumSlotsPerTaskManager(config.slots)
          .setCommonBindAddress("127.0.0.1").withRandomPorts().build());
      manager = null;
    }
  }

  void start(int workers) throws Exception {
    if (mini != null) { mini.start(); return; }
    manager.startCluster();
    client = new RestClusterClient<>(settings, "capacity");
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
    while (client.getClusterOverview().get(5, TimeUnit.SECONDS).getNumTaskManagersConnected() != workers) {
      if (System.nanoTime() >= deadline) { throw new IllegalStateException("Workers did not register before deadline"); }
      Thread.sleep(100);
    }
  }

  JobID submit(StreamGraph graph) throws Exception {
    if (mini == null) { graph.serializeUserDefinedInstances(); }
    return mini != null ? mini.submitJob(graph).get(30, TimeUnit.SECONDS).getJobID()
        : client.submitJob(graph).get(30, TimeUnit.SECONDS);
  }

  CompletableFuture<JobResult> result(JobID id) {
    return mini != null ? mini.requestJobResult(id) : client.requestJobResult(id);
  }

  CompletableFuture<Long> checkpoint(JobID id) {
    return mini != null ? mini.triggerCheckpoint(id, CheckpointType.FULL) : client.triggerCheckpoint(id, CheckpointType.FULL);
  }

  void cancel(JobID id) throws Exception {
    if (mini != null) { mini.cancelJob(id).get(10, TimeUnit.SECONDS); }
    else if (!client.getJobStatus(id).get(10, TimeUnit.SECONDS).isGloballyTerminalState()) {
      client.cancel(id).get(10, TimeUnit.SECONDS);
    }
  }

  void close() throws Exception {
    if (mini != null) { mini.closeAsync().get(30, TimeUnit.SECONDS); }
    else {
      if (client != null) { client.close(); }
      manager.closeAsync().get(30, TimeUnit.SECONDS);
    }
  }
}
