package org.metadatacenter.cedar.worker;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.metadatacenter.server.search.util.RegenerateInclusionSubgraphTask;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class InclusionSubgraphRegenerationManagerTest {

  private InclusionSubgraphRegenerationManager manager;

  @AfterEach
  void stopManager() throws Exception {
    if (manager != null) {
      manager.stop();
    }
  }

  @Test
  void listingReturnsANewestFirstSnapshot() throws Exception {
    manager = new InclusionSubgraphRegenerationManager(
        () -> new RegenerateInclusionSubgraphTask.Outcome(0, List.of()));
    manager.start();
    var first = manager.submit().job();
    awaitStatus(first, InclusionSubgraphRegenerationManager.Status.SUCCEEDED);
    var snapshot = manager.list();
    var second = manager.submit().job();
    awaitStatus(second, InclusionSubgraphRegenerationManager.Status.SUCCEEDED);
    assertEquals(List.of(second.getId(), first.getId()), manager.list().stream().map(JobStatus::jobId).toList());
    assertEquals(List.of(first.getId()), snapshot.stream().map(JobStatus::jobId).toList());
  }

  @Test
  void rejectsAnOverlappingRegenerationAndExposesTheRunningJob() throws Exception {
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    manager = new InclusionSubgraphRegenerationManager(() -> {
      started.countDown();
      assertTrue(release.await(10, TimeUnit.SECONDS));
      return new RegenerateInclusionSubgraphTask.Outcome(0, List.of());
    });
    manager.start();

    InclusionSubgraphRegenerationManager.StartResult first = manager.submit();
    assertTrue(started.await(10, TimeUnit.SECONDS));
    InclusionSubgraphRegenerationManager.StartResult overlapping = manager.submit();

    assertTrue(first.accepted());
    assertFalse(overlapping.accepted());
    assertEquals(first.job().getId(), overlapping.job().getId());
    assertEquals(InclusionSubgraphRegenerationManager.Status.RUNNING, overlapping.job().getStatus());
    assertNull(overlapping.job().getUnreadableArtifacts());
    JobStatus running = overlapping.job().toStatus();
    assertEquals(JobStatus.State.RUNNING, running.state());
    assertNotNull(running.startedAt());
    assertNull(running.finishedAt());

    release.countDown();
    awaitStatus(first.job(), InclusionSubgraphRegenerationManager.Status.SUCCEEDED);
    assertNotNull(first.job().getCompletedAt());
    assertEquals(List.of(), first.job().getUnreadableArtifacts());
    JobStatus complete = first.job().toStatus();
    assertEquals(JobStatus.State.COMPLETE, complete.state());
    assertEquals(first.job().getCompletedAt().toString(), complete.finishedAt());
    assertEquals(JobStatus.INCLUSION_SUBGRAPH, complete.kind());
    assertFalse(complete.overdue());
    assertNull(complete.deadlineAt(), "a regeneration holds no claim with a deadline");
  }

  @Test
  void aSucceededJobNamesTheArtifactsItCouldNotRead() throws Exception {
    manager = new InclusionSubgraphRegenerationManager(
        () -> new RegenerateInclusionSubgraphTask.Outcome(2, List.of("element-1", "template-7")));
    manager.start();

    InclusionSubgraphRegenerationManager.Job job = manager.submit().job();
    awaitStatus(job, InclusionSubgraphRegenerationManager.Status.SUCCEEDED);

    assertEquals(List.of("element-1", "template-7"), job.getUnreadableArtifacts());
    assertNull(job.getError());
  }

  @Test
  void recordsAJobFailureForTheStatusEndpoint() throws Exception {
    manager = new InclusionSubgraphRegenerationManager(() -> {
      throw new IllegalStateException("graph unavailable");
    });
    manager.start();

    InclusionSubgraphRegenerationManager.Job job = manager.submit().job();
    awaitStatus(job, InclusionSubgraphRegenerationManager.Status.FAILED);

    assertEquals("graph unavailable", job.getError());
    assertEquals(JobStatus.State.FAILED, job.toStatus().state());
    assertEquals("graph unavailable", job.toStatus().failure());
    assertEquals(job, manager.find(job.getId()).orElseThrow());
  }

  @Test
  void aFailureWithoutAMessageIsNamedByItsClass() throws Exception {
    manager = new InclusionSubgraphRegenerationManager(() -> {
      throw new IllegalStateException();
    });
    manager.start();

    InclusionSubgraphRegenerationManager.Job job = manager.submit().job();
    awaitStatus(job, InclusionSubgraphRegenerationManager.Status.FAILED);

    assertEquals("IllegalStateException", job.getError());
  }

  @Test
  void aManagerThatIsNotRunningRefusesAJobUntilItIsStartedAgain() throws Exception {
    manager = new InclusionSubgraphRegenerationManager(() -> new RegenerateInclusionSubgraphTask.Outcome(0, List.of()));
    manager.stop(); // stopping a manager that never started is harmless
    assertThrows(IllegalStateException.class, manager::submit);

    manager.start();
    manager.start(); // a second start keeps the running executor
    awaitStatus(manager.submit().job(), InclusionSubgraphRegenerationManager.Status.SUCCEEDED);

    manager.stop();
    assertThrows(IllegalStateException.class, manager::submit);

    manager.start();
    awaitStatus(manager.submit().job(), InclusionSubgraphRegenerationManager.Status.SUCCEEDED);
  }

  @Test
  void theHistoryKeepsTheHundredMostRecentJobs() throws Exception {
    manager = new InclusionSubgraphRegenerationManager(() -> new RegenerateInclusionSubgraphTask.Outcome(0, List.of()));
    manager.start();

    InclusionSubgraphRegenerationManager.Job first = null;
    InclusionSubgraphRegenerationManager.Job last = null;
    for (int i = 0; i < 101; i++) {
      InclusionSubgraphRegenerationManager.StartResult result = manager.submit();
      assertTrue(result.accepted(), "a finished job leaves room for the next");
      last = result.job();
      if (first == null) first = last;
      awaitStatus(last, InclusionSubgraphRegenerationManager.Status.SUCCEEDED);
    }

    assertTrue(manager.find(first.getId()).isEmpty());
    assertEquals(last, manager.find(last.getId()).orElseThrow());
  }

  private static void awaitStatus(InclusionSubgraphRegenerationManager.Job job,
                                  InclusionSubgraphRegenerationManager.Status expected)
      throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (job.getStatus() != expected && System.nanoTime() < deadline) {
      Thread.sleep(10);
    }
    assertEquals(expected, job.getStatus());
  }
}
