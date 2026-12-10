package org.metadatacenter.worker;

import org.jspecify.annotations.Nullable;
import io.dropwizard.lifecycle.Managed;
import org.metadatacenter.server.logging.AppLogNotRetryableException;
import org.metadatacenter.server.logging.AppLoggerExecutorService;
import org.metadatacenter.server.logging.AppLoggerQueueService;
import org.metadatacenter.server.logging.model.AppLogMessage;
import org.metadatacenter.server.queue.util.RepeatedFailureLogger;
import org.metadatacenter.util.json.JsonMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

public class AppLoggerQueueProcessor implements Managed, QueueProcessorMonitor {

  private static final Logger log = LoggerFactory.getLogger(AppLoggerQueueProcessor.class);

  private final AppLoggerQueueService appLoggerQueueService;
  private final AppLoggerExecutorService appLoggerExecutorService;
  private final long handlingRetryDelayMillis;
  private final long consumerRetryDelayMillis;
  private volatile boolean doProcessing;
  private @Nullable ExecutorService executor;
  private @Nullable Future<?> workerFuture;
  private volatile @Nullable Instant lastFailureAt;
  private volatile @Nullable Instant lastSuccessAt;
  private final RepeatedFailureLogger consumerFailureLogger = new RepeatedFailureLogger();

  public AppLoggerQueueProcessor(AppLoggerQueueService appLoggerQueueService,
                                 AppLoggerExecutorService appLoggerExecutorService) {
    this(appLoggerQueueService, appLoggerExecutorService, HANDLING_RETRY_DELAY_MILLIS);
  }

  AppLoggerQueueProcessor(AppLoggerQueueService appLoggerQueueService,
                          AppLoggerExecutorService appLoggerExecutorService,
                          long handlingRetryDelayMillis) {
    this(appLoggerQueueService, appLoggerExecutorService, handlingRetryDelayMillis, RETRY_DELAY_SECONDS * 1000L);
  }

  /** As above, waiting {@code consumerRetryDelayMillis} rather than ten seconds after the consumer fails. */
  AppLoggerQueueProcessor(AppLoggerQueueService appLoggerQueueService,
                          AppLoggerExecutorService appLoggerExecutorService,
                          long handlingRetryDelayMillis, long consumerRetryDelayMillis) {
    this.appLoggerQueueService = appLoggerQueueService;
    this.appLoggerExecutorService = appLoggerExecutorService;
    this.handlingRetryDelayMillis = handlingRetryDelayMillis;
    this.consumerRetryDelayMillis = consumerRetryDelayMillis;
    doProcessing = true;
  }

  private static final int RETRY_DELAY_SECONDS = 10;
  private static final int MAX_HANDLING_ATTEMPTS = 3;
  private static final int HANDLING_RETRY_DELAY_MILLIS = 1000;
  // A request logs a dozen messages, so a backlog is the normal state under any load, and one commit
  // per message is what bounded this consumer. The batch is small enough to hold its row locks only
  // briefly, which the live aggregator reading the same rows depends on.
  static final int BATCH_SIZE = 200;

  private void digestMessages() {
    log.info("AppLoggerQueueProcessor.start()");
    while (doProcessing) {
      try {
        consumeMessages();
      } catch (Exception e) {
        if (doProcessing) {
          markFailure();
          // The consumer must never die silently: log the failure and keep retrying, so a
          // queue (Redis) outage suspends processing instead of ending it. An outage lasts across
          // many retries, so only the first failure carries a stack trace
          consumerFailureLogger.report(log, "The application log queue consumer failed, probably because "
              + "the queue (Redis) became unreachable. Retrying in " + consumerRetryDelayMillis + " ms.",
              "failures", e);
          try {
            Thread.sleep(consumerRetryDelayMillis);
          } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            return;
          }
        }
      }
    }
    log.info("AppLoggerQueueProcessor finished gracefully");
  }

  private void consumeMessages() {
    appLoggerQueueService.initializeBlockingQueue();
    markSuccess();
    log.info("Message count in queue:" + appLoggerQueueService.messageCount());
    List<String> logMessages;
    while (doProcessing) {
      logMessages = appLoggerQueueService.waitForMessages();
      if (logMessages == null || logMessages.isEmpty()) {
        continue;
      }
      if (!doProcessing) {
        // Leave a message claimed during shutdown in the processing list. The next worker
        // initialization recovers it ahead of newer work, so shutdown cannot discard it.
        break;
      }
      List<String> claimed = new ArrayList<>();
      claimed.add(logMessages.get(1));
      claimed.addAll(appLoggerQueueService.claimAvailableMessages(BATCH_SIZE - 1));
      List<AppLogMessage> messages = new ArrayList<>();
      List<String> rawMessages = new ArrayList<>();
      for (String value : claimed) {
        AppLogMessage appLog = null;
        Exception messageError = null;
        try {
          appLog = JsonMapper.TOLERANT_MAPPER.readValue(value, AppLogMessage.class);
        } catch (IOException e) {
          log.error("There was an error while deserializing message", e);
          markFailure();
          messageError = e;
        }
        if (appLog != null) {
          messages.add(appLog);
          rawMessages.add(value);
        } else if (doProcessing) {
          log.warn("Unable to handle message, it is null.");
          deadLetter(value, messageError == null
              ? new IllegalArgumentException("The application log message was null") : messageError);
        }
      }
      if (!doProcessing) {
        break;
      }
      if (messages.size() == 1) {
        handleWithRetries(messages.get(0), rawMessages.get(0));
      } else if (!messages.isEmpty()) {
        handleBatch(messages, rawMessages);
      }
    }
  }

  private void handleBatch(List<AppLogMessage> messages, List<String> rawMessages) {
    boolean applied = false;
    try {
      appLoggerExecutorService.handleLogs(messages);
      applied = true;
    } catch (Exception e) {
      markFailure();
      // One unwritable message must not park its neighbours, so each is handled on its own.
      log.warn("An application log batch of {} failed; handling its messages one at a time", messages.size(), e);
    }
    if (applied) {
      if (!appLoggerQueueService.acknowledgeAll(rawMessages)) {
        throw new IllegalStateException("The processed batch could not be acknowledged");
      }
      markSuccess();
    } else {
      for (int i = 0; i < messages.size() && doProcessing; i++) {
        handleWithRetries(messages.get(i), rawMessages.get(i));
      }
    }
  }

  @Override
  public void start() throws Exception {
    executor = Executors.newSingleThreadExecutor();
    workerFuture = executor.submit(this::digestMessages);
  }

  @Override
  public void stop() throws Exception {
    log.info("AppLoggerQueueProcessor.stop()");
    log.info("Set looping flag to false");
    doProcessing = false;
    appLoggerQueueService.interruptWait();
    if (executor != null) {
      executor.shutdownNow();
      executor.awaitTermination(5, TimeUnit.SECONDS);
    }
    log.info("Close Jedis");
    appLoggerQueueService.close();
  }

  private void handleWithRetries(AppLogMessage message, String rawMessage) {
    for (int attempt = 1; attempt <= MAX_HANDLING_ATTEMPTS; attempt++) {
      if (!doProcessing) {
        return;
      }
      try {
        appLoggerExecutorService.handleLog(message);
        if (!appLoggerQueueService.acknowledge(rawMessage)) {
          throw new IllegalStateException("The processed message could not be acknowledged");
        }
        markSuccess();
        return;
      } catch (Exception e) {
        markFailure();
        // A message the executor rejects as unwritable fails the same way every time. Each retry would hold up the
        // single consumer for a second while the live logs queue behind it.
        if (e instanceof AppLogNotRetryableException || attempt == MAX_HANDLING_ATTEMPTS) {
          deadLetter(rawMessage, e);
          return;
        }
        try {
          Thread.sleep(handlingRetryDelayMillis);
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          return;
        }
      }
    }
  }

  private void deadLetter(String rawMessage, Exception cause) {
    switch (appLoggerQueueService.deadLetterWithinCeiling(rawMessage)) {
      case PARKED -> log.error("The application log message was moved to "
          + appLoggerQueueService.getDeadLetterQueueName(), cause);
      case SHED -> log.error("The application log message was dropped, because "
          + appLoggerQueueService.getDeadLetterQueueName() + " is at its ceiling of "
          + appLoggerQueueService.getCeiling().maxDeadLetter() + " messages; "
          + appLoggerQueueService.getDeadLetterShedCounterName() + " counts such drops", cause);
      case IN_FLIGHT -> log.error("The application log message could not be moved to the dead-letter queue; "
          + "it remains in-flight for recovery", cause);
    }
  }

  private void markFailure() { lastFailureAt = Instant.now(); }
  private void markSuccess() { lastSuccessAt = Instant.now(); }

  @Override public String getProcessorName() { return "app-log"; }
  @Override public boolean isRunning() { return doProcessing && workerFuture != null && !workerFuture.isDone(); }
  @Override public @Nullable Instant getLastFailureAt() { return lastFailureAt; }
  @Override public @Nullable Instant getLastSuccessAt() { return lastSuccessAt; }
}
