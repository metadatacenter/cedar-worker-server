package org.metadatacenter.cedar.worker;

import org.jspecify.annotations.Nullable;
import io.dropwizard.lifecycle.Managed;
import org.metadatacenter.config.CedarConfig;
import org.metadatacenter.rest.context.CedarRequestContext;
import org.metadatacenter.rest.context.CedarRequestContextFactory;
import org.metadatacenter.server.search.util.RegenerateInclusionSubgraphTask;
import org.metadatacenter.server.service.UserService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public class InclusionSubgraphRegenerationManager implements Managed {

  private static final Logger log = LoggerFactory.getLogger(InclusionSubgraphRegenerationManager.class);
  private static final int MAX_RETAINED_JOBS = 100;

  @FunctionalInterface
  interface Regeneration {
    RegenerateInclusionSubgraphTask.Outcome run() throws Exception;
  }

  public enum Status {
    QUEUED, RUNNING, SUCCEEDED, FAILED
  }

  public static final class Job {
    private final String id;
    private final Instant submittedAt;
    private volatile Status status;
    private volatile @Nullable Instant startedAt;
    private volatile @Nullable Instant completedAt;
    private volatile @Nullable String error;
    private volatile @Nullable List<String> unreadableArtifacts;

    private Job() {
      id = UUID.randomUUID().toString();
      submittedAt = Instant.now();
      status = Status.QUEUED;
    }

    public String getId() { return id; }
    public Instant getSubmittedAt() { return submittedAt; }
    public Status getStatus() { return status; }
    public @Nullable Instant getStartedAt() { return startedAt; }
    public @Nullable Instant getCompletedAt() { return completedAt; }
    public @Nullable String getError() { return error; }

    /**
     * The artifacts a succeeded run left as they were because the artifact server answered
     * something other than 200 for them. Their arcs are neither refreshed nor removed; a run that
     * read every artifact reports an empty list. Null until the job completes.
     */
    public @Nullable List<String> getUnreadableArtifacts() { return unreadableArtifacts; }

    /** This job in the shape every server that runs jobs reports one. */
    public JobStatus toStatus() {
      return JobStatus.of(this);
    }

    private boolean isActive() {
      return status == Status.QUEUED || status == Status.RUNNING;
    }
  }

  public record StartResult(boolean accepted, Job job) {}

  private final Regeneration regeneration;
  private final Map<String, Job> jobs = new LinkedHashMap<>();
  private @Nullable ExecutorService executor;
  private @Nullable Job activeJob;

  public InclusionSubgraphRegenerationManager(CedarConfig cedarConfig, UserService userService) {
    this(() -> {
      CedarRequestContext context = CedarRequestContextFactory.fromAdminUser(cedarConfig, userService);
      return new RegenerateInclusionSubgraphTask(cedarConfig).regenerateInclusionSubgraph(context);
    });
  }

  InclusionSubgraphRegenerationManager(Regeneration regeneration) {
    this.regeneration = regeneration;
  }

  @Override
  public synchronized void start() {
    if (executor == null || executor.isShutdown()) {
      executor = Executors.newSingleThreadExecutor();
    }
  }

  public synchronized StartResult submit() {
    if (activeJob != null && activeJob.isActive()) {
      return new StartResult(false, activeJob);
    }
    if (executor == null || executor.isShutdown()) {
      throw new IllegalStateException("The inclusion-subgraph job manager is not running");
    }
    Job job = new Job();
    activeJob = job;
    jobs.put(job.id, job);
    trimHistory();
    executor.execute(() -> execute(job));
    return new StartResult(true, job);
  }

  /** Snapshot the retained jobs newest first, without exposing the mutable retention map. */
  public synchronized List<JobStatus> list() {
    var retained = new java.util.ArrayList<>(jobs.values());
    java.util.Collections.reverse(retained);
    return retained.stream().map(Job::toStatus).toList();
  }

  public synchronized Optional<Job> find(String id) {
    return Optional.ofNullable(jobs.get(id));
  }

  private void execute(Job job) {
    job.startedAt = Instant.now();
    job.status = Status.RUNNING;
    Status terminalStatus;
    try {
      RegenerateInclusionSubgraphTask.Outcome outcome = regeneration.run();
      job.unreadableArtifacts = outcome.unreadableArtifacts();
      terminalStatus = Status.SUCCEEDED;
    } catch (Exception e) {
      job.error = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
      terminalStatus = Status.FAILED;
      log.error("Inclusion-subgraph regeneration job {} failed", job.id, e);
    }
    job.completedAt = Instant.now();
    // Publish the terminal state last so a status reader cannot see completion without its
    // timestamp (or a failure without its error detail).
    job.status = terminalStatus;
  }

  private void trimHistory() {
    while (jobs.size() > MAX_RETAINED_JOBS) {
      String oldest = jobs.keySet().iterator().next();
      if (activeJob != null && oldest.equals(activeJob.id)) {
        return;
      }
      jobs.remove(oldest);
    }
  }

  @Override
  public synchronized void stop() throws InterruptedException {
    if (executor != null) {
      executor.shutdown();
      if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
        executor.shutdownNow();
      }
    }
  }
}
