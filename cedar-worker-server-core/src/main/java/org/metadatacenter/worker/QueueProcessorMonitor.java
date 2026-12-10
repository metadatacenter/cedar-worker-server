package org.metadatacenter.worker;

import org.jspecify.annotations.Nullable;
import java.time.Instant;

public interface QueueProcessorMonitor {

  String getProcessorName();

  boolean isRunning();

  @Nullable Instant getLastFailureAt();

  @Nullable Instant getLastSuccessAt();
}
