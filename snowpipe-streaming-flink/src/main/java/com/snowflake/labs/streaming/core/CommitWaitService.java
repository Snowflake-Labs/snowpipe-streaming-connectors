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

package com.snowflake.labs.streaming.core;

import com.snowflake.ingest.streaming.ChannelStatus;
import com.snowflake.ingest.streaming.ChannelStatusBatch;
import com.snowflake.ingest.streaming.ErrorCode;
import com.snowflake.ingest.streaming.SFException;
import com.snowflake.ingest.streaming.SnowflakeStreamingIngestChannel;
import com.snowflake.ingest.streaming.SnowflakeStreamingIngestClient;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Coalesces named-channel commit waits on a shared {@link SnowflakeStreamingIngestClient} into a
 * single periodic {@link SnowflakeStreamingIngestClient#getChannelStatus(List)} call.
 */
final class CommitWaitService {
  static final int MAX_BATCH_SIZE = 1_000;
  private static final Logger LOG = LoggerFactory.getLogger(CommitWaitService.class);

  private final SnowflakeStreamingIngestClient client;
  private final String clientName;
  private final long pollNanos;
  private final int batchLimit;
  private final LongSupplier clock;
  private final List<Ticket> tickets = new ArrayList<>();
  private Thread poller;
  private boolean pollScheduled;
  private long nextPollNanos;
  private long sequence;
  private long cycleCutoff;
  private int inFlightPolls;
  private boolean closed;
  private Runnable deferredClose;

  CommitWaitService(SnowflakeStreamingIngestClient client, Duration pollInterval, String clientName) {
    this(client, pollInterval, clientName, MAX_BATCH_SIZE, System::nanoTime);
  }

  CommitWaitService(SnowflakeStreamingIngestClient client, Duration pollInterval, String clientName,
      int batchLimit, LongSupplier clock) {
    this.client = Objects.requireNonNull(client, "client");
    this.clientName = Objects.requireNonNull(clientName, "clientName");
    this.clock = Objects.requireNonNull(clock, "clock");
    Objects.requireNonNull(pollInterval, "pollInterval");
    try {
      this.pollNanos = pollInterval.toNanos();
    } catch (ArithmeticException e) {
      throw new IllegalArgumentException("commitStatusPollInterval is too large", e);
    }
    if (pollNanos <= 0 || pollNanos % TimeUnit.MILLISECONDS.toNanos(1) != 0) {
      throw new IllegalArgumentException("commitStatusPollInterval must be a positive whole number of milliseconds");
    }
    if (batchLimit < 1 || batchLimit > MAX_BATCH_SIZE) {
      throw new IllegalArgumentException("batchLimit must be between 1 and " + MAX_BATCH_SIZE);
    }
    this.batchLimit = batchLimit;
  }

  ChannelStatus await(String channelName, SnowflakeStreamingIngestChannel channel,
      Predicate<String> committed, Duration timeout)
      throws InterruptedException, ExecutionException, TimeoutException {
    return await(channelName, channel, committed, timeout, new AtomicInteger());
  }

  ChannelStatus await(String channelName, SnowflakeStreamingIngestChannel channel,
      Predicate<String> committed, Duration timeout, AtomicInteger observations)
      throws InterruptedException, ExecutionException, TimeoutException {
    try (WaitHandle handle = register(channelName, channel, committed, timeout, observations)) {
      return handle.await();
    }
  }

  WaitHandle register(String channelName, SnowflakeStreamingIngestChannel channel,
      Predicate<String> committed, Duration timeout, AtomicInteger observations) {
    Objects.requireNonNull(channelName, "channelName");
    Objects.requireNonNull(channel, "channel");
    Objects.requireNonNull(committed, "committed");
    Objects.requireNonNull(observations, "observations");
    if (timeout.isNegative()) {
      throw new IllegalArgumentException("Duration must not be negative");
    }
    long budgetNanos = timeout.compareTo(Duration.ofNanos(Long.MAX_VALUE)) >= 0 ? Long.MAX_VALUE : timeout.toNanos();
    long startNanos = clock.getAsLong();
    Ticket ticket;
    synchronized (this) {
      if (closed) {
        throw new IllegalStateException("Commit observation is closed");
      }
      for (Ticket existing : tickets) {
        if (existing.channelName.equals(channelName)) {
          throw new IllegalStateException("A commit wait is already active for channel " + channelName);
        }
      }
      ticket = new Ticket(channelName, channel, committed, startNanos, budgetNanos, sequence++, observations);
      tickets.add(ticket);
      if (!pollScheduled) {
        pollScheduled = true;
        nextPollNanos = startNanos + pollNanos;
      }
      if (poller == null) {
        poller = new Thread(this::runPoller, "commit-status-" + Integer.toHexString(clientName.hashCode()));
        poller.setDaemon(true);
        poller.start();
      }
      notifyAll();
    }
    return new WaitHandle(ticket);
  }

  final class WaitHandle implements AutoCloseable {
    private final Ticket ticket;
    private boolean closedHandle;

    private WaitHandle(Ticket ticket) {
      this.ticket = ticket;
    }

    ChannelStatus await() throws InterruptedException, ExecutionException, TimeoutException {
      long elapsed = Math.max(0L, clock.getAsLong() - ticket.startNanos);
      long remaining = elapsed >= ticket.budgetNanos ? 0L : ticket.budgetNanos - elapsed;
      try {
        return ticket.result.get(remaining, TimeUnit.NANOSECONDS);
      } catch (TimeoutException e) {
        throw timeoutFailure();
      } catch (ExecutionException e) {
        if (e.getCause() instanceof TimeoutException) {
          throw (TimeoutException) e.getCause();
        }
        throw e;
      } finally {
        close();
      }
    }

    @Override
    public void close() {
      synchronized (CommitWaitService.this) {
        if (closedHandle) {
          return;
        }
        closedHandle = true;
        ticket.cancelled = true;
        tickets.remove(ticket);
        if (tickets.isEmpty()) {
          pollScheduled = false;
        }
        CommitWaitService.this.notifyAll();
      }
    }
  }

  synchronized boolean closeIfIdle(Runnable onIdleClose) {
    Objects.requireNonNull(onIdleClose, "onIdleClose");
    closed = true;
    pollScheduled = false;
    for (Ticket ticket : tickets) {
      ticket.cancelled = true;
      ticket.result.completeExceptionally(new IllegalStateException("Commit observation is closed"));
    }
    tickets.clear();
    notifyAll();
    if (inFlightPolls > 0) {
      deferredClose = onIdleClose;
      return false;
    }
    return true;
  }

  synchronized int pendingWaits() { return tickets.size(); }
  synchronized int inFlightPolls() { return inFlightPolls; }
  synchronized boolean isPollScheduled() { return pollScheduled; }
  synchronized boolean isClosed() { return closed; }
  synchronized void signal() { notifyAll(); }

  private void runPoller() {
    while (true) {
      List<Ticket> batch;
      synchronized (this) {
        long now = clock.getAsLong();
        expireTickets(now);
        if (tickets.isEmpty()) {
          pollScheduled = false;
          if (closed) { return; }
          waitQuietly(0);
          continue;
        }
        batch = selectBatch(cycleCutoff);
        if (batch.isEmpty()) {
          long waitNanos = nextWaitNanos(now);
          if (waitNanos > 0) {
            waitQuietly(waitNanos);
            continue;
          }
          nextPollNanos = now + pollNanos;
          cycleCutoff = sequence;
          batch = selectBatch(cycleCutoff);
          if (batch.isEmpty()) { continue; }
        }
        inFlightPolls++;
      }
      pollBatch(batch);
    }
  }

  private List<Ticket> selectBatch(long cutoff) {
    List<Ticket> eligible = new ArrayList<>();
    for (Ticket ticket : tickets) {
      if (!ticket.cancelled && ticket.readySince < cutoff) {
        eligible.add(ticket);
      }
    }
    eligible.sort(Comparator.comparingLong(t -> t.readySince));
    return eligible.isEmpty() ? Collections.emptyList()
        : new ArrayList<>(eligible.subList(0, Math.min(eligible.size(), batchLimit)));
  }

  private void pollBatch(List<Ticket> batch) {
    List<String> names = new ArrayList<>(batch.size());
    for (Ticket ticket : batch) {
      names.add(ticket.channelName);
    }
    long sdkStart = clock.getAsLong();
    ChannelStatusBatch response = null;
    Throwable batchFailure = null;
    try {
      // SDK 1.9.4 serves getChannelStatus from its native cache (300 s cold-init timeout,
      // background HTTP retries, client invalidation after 5 failed cycles); an escaping exception
      // is a client-level failure, so fail active batch waiters rather than re-polling.
      response = client.getChannelStatus(Collections.unmodifiableList(names));
    } catch (Throwable t) {
      batchFailure = t;
    }
    long sdkNanos = clock.getAsLong() - sdkStart;
    Map<String, ChannelStatus> statuses = response == null ? null : response.getChannelStatusBatch();

    ChannelStatus[] reachedStatus = new ChannelStatus[batch.size()];
    Throwable[] failures = new Throwable[batch.size()];
    int reached = 0, behind = 0, failed = 0;
    long now = clock.getAsLong();
    for (int i = 0; i < batch.size(); i++) {
      Ticket ticket = batch.get(i);
      ticket.observations.incrementAndGet();
      if (batchFailure != null) {
        failures[i] = batchFailure;
      } else if (ticket.expired(now)) {
        failures[i] = timeoutFailure();
      } else {
        evaluate(ticket, statuses == null ? null : statuses.get(ticket.channelName), now, reachedStatus, failures, i);
      }
      if (reachedStatus[i] != null) { reached++; }
      else if (failures[i] != null) { failed++; }
      else { behind++; }
    }

    Runnable cleanup = null;
    synchronized (this) {
      for (int i = 0; i < batch.size(); i++) {
        Ticket ticket = batch.get(i);
        ticket.readySince = sequence++;
        if (reachedStatus[i] != null || failures[i] != null) {
          tickets.remove(ticket);
        }
      }
      long after = clock.getAsLong();
      expireTickets(after);
      if (tickets.isEmpty()) {
        pollScheduled = false;
      } else if (pollScheduled && after - nextPollNanos >= 0 && selectBatch(cycleCutoff).isEmpty()) {
        nextPollNanos = after + (pollNanos - (after - nextPollNanos) % pollNanos);
      }
      if (--inFlightPolls == 0 && closed && deferredClose != null) {
        cleanup = deferredClose;
        deferredClose = null;
      }
      notifyAll();
    }

    if (LOG.isDebugEnabled()) {
      LOG.debug("operation=commitStatusBatch client={} batchSize={} reached={} behind={} failed={} sdkMs={}",
          IngestDiagnostics.identifier(clientName), names.size(), reached, behind, failed,
          TimeUnit.NANOSECONDS.toMillis(sdkNanos));
    }
    for (int i = 0; i < batch.size(); i++) {
      if (reachedStatus[i] != null) { batch.get(i).result.complete(reachedStatus[i]); }
      else if (failures[i] != null) { batch.get(i).result.completeExceptionally(failures[i]); }
    }
    if (cleanup != null) {
      Thread cleaner = new Thread(cleanup, "ingest-client-" + Integer.toHexString(clientName.hashCode()) + "-cleanup");
      cleaner.setDaemon(true);
      cleaner.start();
    }
  }

  private static void evaluate(Ticket ticket, ChannelStatus status, long now,
      ChannelStatus[] reachedStatus, Throwable[] failures, int index) {
    if (status == null) {
      failures[index] = new IllegalStateException("Commit status missing from SDK response");
    } else if (!"SUCCESS".equals(status.getStatusCode())) {
      failures[index] = new SFException(ErrorCode.INVALID_CHANNEL_ERROR,
          "Channel is invalid in the remote with status: " + status.getStatusCode());
    } else if (ticket.channel.isClosed()) {
      failures[index] = new SFException(ErrorCode.CLOSED_CHANNEL_ERROR, "Channel is closed");
    } else {
      try {
        if (!ticket.predicate.test(status.getLatestCommittedOffsetToken())) { return; }
      } catch (Exception e) {
        failures[index] = new SFException(ErrorCode.TOKEN_CHECKER_ERROR,
            "Unexpected error when comparing lastCommittedOffsetToken with tokenChecker", e);
        return;
      }
      if (ticket.channel.isClosed()) {
        failures[index] = new SFException(ErrorCode.CLOSED_CHANNEL_ERROR, "Channel is closed");
      } else if (ticket.expired(now)) {
        failures[index] = timeoutFailure();
      } else {
        reachedStatus[index] = status;
      }
    }
  }

  private void expireTickets(long now) {
    tickets.removeIf(ticket -> {
      if (ticket.cancelled) { return true; }
      if (ticket.expired(now)) {
        ticket.result.completeExceptionally(timeoutFailure());
        return true;
      }
      return false;
    });
  }

  private long nextWaitNanos(long now) {
    long wait = pollScheduled ? Math.max(0L, nextPollNanos - now) : Long.MAX_VALUE;
    for (Ticket ticket : tickets) {
      wait = Math.min(wait, Math.max(0L, ticket.budgetNanos - (now - ticket.startNanos)));
    }
    return wait;
  }

  private void waitQuietly(long nanos) {
    try {
      if (nanos <= 0) { wait(); }
      else { TimeUnit.NANOSECONDS.timedWait(this, nanos); }
    } catch (InterruptedException ignored) {
    }
  }

  private static TimeoutException timeoutFailure() {
    return new TimeoutException("Wait for commit timed out");
  }

  private static final class Ticket {
    final String channelName;
    final SnowflakeStreamingIngestChannel channel;
    final Predicate<String> predicate;
    final long startNanos, budgetNanos;
    final AtomicInteger observations;
    final CompletableFuture<ChannelStatus> result = new CompletableFuture<>();
    long readySince;
    volatile boolean cancelled;

    Ticket(String channelName, SnowflakeStreamingIngestChannel channel, Predicate<String> predicate,
        long startNanos, long budgetNanos, long readySince, AtomicInteger observations) {
      this.channelName = channelName;
      this.channel = channel;
      this.predicate = predicate;
      this.startNanos = startNanos;
      this.budgetNanos = budgetNanos;
      this.readySince = readySince;
      this.observations = observations;
    }

    boolean expired(long now) { return now - startNanos >= budgetNanos; }
  }
}
