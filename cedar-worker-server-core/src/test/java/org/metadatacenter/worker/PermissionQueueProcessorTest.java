package org.metadatacenter.worker;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.metadatacenter.config.CacheServerPersistent;
import org.metadatacenter.exception.CedarProcessingException;
import org.metadatacenter.server.queue.util.EmbeddedRedis;
import org.metadatacenter.server.queue.util.PermissionQueueService;
import org.metadatacenter.server.queue.util.QueueTestConfig;
import org.metadatacenter.server.search.SearchPermissionQueueEvent;
import org.metadatacenter.server.search.SearchPermissionQueueEventType;
import org.metadatacenter.server.search.permission.SearchPermissionExecutorService;
import org.mockito.ArgumentCaptor;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * The search-permission consumer, driven end to end against a real Redis.
 * <p>
 * This is the loop that keeps the search index's permissions in step with the graph. Its contract
 * is easy to state and was previously unchecked: what is enqueued gets handled, in order; one bad
 * message does not stop the ones behind it; and stop() ends the loop promptly rather than leaving a
 * thread running or hanging shutdown.
 */
@Timeout(60)
@Tag("integration")
class PermissionQueueProcessorTest {

  private static final long TEST_RETRY_DELAY_MILLIS = 10;

  private EmbeddedRedis redis;
  private PermissionQueueService queueService;
  private PermissionQueueProcessor processor;

  private void startWith(SearchPermissionExecutorService executor) throws Exception {
    redis = EmbeddedRedis.start();
    CacheServerPersistent config = QueueTestConfig.onPort(redis.port());
    queueService = new PermissionQueueService(config);
    processor = new PermissionQueueProcessor(queueService, executor, TEST_RETRY_DELAY_MILLIS);
    processor.start();
  }

  @AfterEach
  void tearDown() throws Exception {
    if (processor != null) {
      processor.stop();
    }
    if (redis != null) {
      redis.close();
    }
  }

  private static SearchPermissionQueueEvent event(String id) {
    return new SearchPermissionQueueEvent(id, SearchPermissionQueueEventType.RESOURCE_PERMISSION_CHANGED);
  }

  /** A producer enqueues; the consumer picks it up and hands it to the executor. */
  @Test
  void anEnqueuedEventReachesTheExecutor() throws Exception {
    SearchPermissionExecutorService executor = mock(SearchPermissionExecutorService.class);
    startWith(executor);

    queueService.enqueueEvent(event("artifact-1"));

    ArgumentCaptor<SearchPermissionQueueEvent> handled =
        ArgumentCaptor.forClass(SearchPermissionQueueEvent.class);
    verify(executor, timeout(20_000)).handleEvent(handled.capture());

    assertEquals("artifact-1", handled.getValue().getId());
    assertEquals(SearchPermissionQueueEventType.RESOURCE_PERMISSION_CHANGED,
        handled.getValue().getEventType());
  }

  @Test
  void eventsAreHandledInTheOrderTheyWereEnqueued() throws Exception {
    SearchPermissionExecutorService executor = mock(SearchPermissionExecutorService.class);
    var handled = new java.util.concurrent.CopyOnWriteArrayList<String>();
    org.mockito.Mockito.doAnswer(call -> {
      handled.add(((SearchPermissionQueueEvent) call.getArgument(0)).getId()); return null;
    }).when(executor).handleEvent(any());
    org.mockito.Mockito.doAnswer(call -> {
      List<SearchPermissionQueueEvent> batch = call.getArgument(0);
      batch.forEach(e -> handled.add(e.getId())); return null;
    }).when(executor).handleEvents(any());
    startWith(executor);
    queueService.enqueueEvent(event("first"));
    queueService.enqueueEvent(event("second"));
    queueService.enqueueEvent(event("third"));
    long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(10);
    while (handled.size() < 3 && System.nanoTime() < deadline) Thread.sleep(10);
    assertEquals(java.util.List.of("first", "second", "third"), handled);
  }

  /**
   * A message the executor chokes on must not take the consumer down with it. The queue is shared
   * across the estate, so one poisonous event stalling the loop would stop every later permission
   * change from reaching the index.
   * <p>
   * The consumer retries a failing event a few times before parking it, so the event behind it
   * waits out those attempts. The window covers them; what it must not cover is the outer loop's
   * far longer reconnect-and-wait, which is what letting the failure escape the message loop would
   * cost.
   */
  @Test
  void afailingEventDoesNotStopTheOnesBehindIt() throws Exception {
    SearchPermissionExecutorService executor = mock(SearchPermissionExecutorService.class);
    doThrow(new RuntimeException("indexing blew up")).when(executor).handleEvent(any());
    doThrow(new RuntimeException("batch failed")).when(executor).handleEvents(any());
    startWith(executor);

    queueService.enqueueEvent(event("poison"));
    queueService.enqueueEvent(event("after-the-poison"));

    // Named rather than counted: the retries of the poisonous event are themselves invocations, so
    // a count would be satisfied without the second event ever being reached. It has to be
    // atLeastOnce for the same reason read the other way — this executor throws on every event, so
    // the second one is retried too, and a bare verify() means times(1), which fails as soon as its
    // poll lands after the second and third attempts rather than between them. That made the test
    // pass or fail on how loaded the machine was.
    verify(executor, timeout(9_000).atLeastOnce())
        .handleEvent(argThat(e -> "after-the-poison".equals(e.getId())));
  }

  /**
   * A transient failure is what the retry is for. The event must end up applied, and must not also
   * be parked - a dead-letter entry for an event that did land would send someone replaying work
   * that was already done.
   */
  @Test
  void anEventThatFailsOnceIsRetriedAndApplied() throws Exception {
    SearchPermissionExecutorService executor = mock(SearchPermissionExecutorService.class);
    doThrow(new RuntimeException("neo4j blipped")).doNothing().when(executor).handleEvent(any());
    startWith(executor);

    queueService.enqueueEvent(event("artifact-1"));

    verify(executor, timeout(20_000).times(2)).handleEvent(any());
    assertEquals(0, queueService.deadLetterCount(), "an event that succeeded must not be parked");
  }

  /**
   * The defect this covers: BLPOP used to take the event off the queue before handling it, so an
   * event the consumer could not apply was logged and forgotten, leaving the search index's
   * permissions silently out of step with the graph. It has to survive somewhere.
   */
  @Test
  void anEventThatKeepsFailingIsParkedRatherThanLost() throws Exception {
    SearchPermissionExecutorService executor = mock(SearchPermissionExecutorService.class);
    doThrow(new RuntimeException("indexing blew up")).when(executor).handleEvent(any());
    doThrow(new RuntimeException("batch failed")).when(executor).handleEvents(any());
    startWith(executor);

    queueService.enqueueEvent(event("artifact-1"));

    verify(executor, timeout(20_000).times(3)).handleEvent(any());

    long deadline = System.currentTimeMillis() + 10_000;
    while (queueService.deadLetterCount() == 0 && System.currentTimeMillis() < deadline) {
      Thread.sleep(100);
    }
    assertEquals(1, queueService.deadLetterCount(),
        "the event the consumer gave up on must be recoverable from the dead-letter queue");

    try (redis.clients.jedis.Jedis jedis = new redis.clients.jedis.Jedis("127.0.0.1", redis.port())) {
      String parked = jedis.lrange(queueService.getDeadLetterQueueName(), 0, -1).get(0);
      assertTrue(parked.contains("artifact-1"), "the parked payload should be the original message");
    }
  }

  /**
   * During an outage nothing can be applied, so giving up on one event would only move on to the next and park the
   * whole queue. The events are held instead, for longer than the attempts last, and applied once the stores answer.
   */
  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(ints = {1, 3})
  void anOutageLongerThanTheAttemptsHoldsTheEventsAndAppliesThem(int events) throws Exception {
    SearchPermissionExecutorService executor = mock(SearchPermissionExecutorService.class);
    var down = new java.util.concurrent.atomic.AtomicBoolean(true);
    var probes = new java.util.concurrent.CountDownLatch(20);
    var applied = java.util.concurrent.ConcurrentHashMap.<String>newKeySet();
    var outage = new CedarProcessingException("OpenSearch is unavailable");
    when(executor.outage()).thenAnswer(call -> {
      probes.countDown();
      return down.get() ? Optional.of(outage) : Optional.empty();
    });
    org.mockito.Mockito.doAnswer(call -> {
      if (down.get()) throw outage;
      applied.add(((SearchPermissionQueueEvent) call.getArgument(0)).getId());
      return null;
    }).when(executor).handleEvent(any());
    org.mockito.Mockito.doAnswer(call -> {
      if (down.get()) throw outage;
      ((List<SearchPermissionQueueEvent>) call.getArgument(0)).forEach(e -> applied.add(e.getId()));
      return null;
    }).when(executor).handleEvents(any());
    enqueueThenStart(executor, events);

    assertTrue(probes.await(20, java.util.concurrent.TimeUnit.SECONDS), "the consumer should keep asking");
    assertEquals(0, queueService.deadLetterCount(), "an outage is no reason to park an event");
    assertEquals(events, queueService.inFlightCount(), "the events stay claimed, so a restart recovers them");
    assertTrue(processor.isRunning());
    assertTrue(processor.getLastFailureAt() != null && (processor.getLastSuccessAt() == null
        || processor.getLastFailureAt().isAfter(processor.getLastSuccessAt())), "the health check reports the outage");

    down.set(false);
    awaitNothingInFlight();
    assertEquals(events, applied.size());
    assertEquals(0, queueService.deadLetterCount());
  }

  /** Attempts spent before an outage are not held against the event after it, and a poison event is still parked. */
  @Test
  void anEventThatStillFailsAfterAnOutageIsParked() throws Exception {
    SearchPermissionExecutorService executor = mock(SearchPermissionExecutorService.class);
    var outage = new CedarProcessingException("OpenSearch is unavailable");
    doThrow(new RuntimeException("this event cannot be applied")).when(executor).handleEvent(any());
    // Two failed attempts with the stores answering, then an outage of three probes, then they answer for good.
    when(executor.outage()).thenReturn(Optional.empty(), Optional.empty(), Optional.of(outage), Optional.of(outage),
        Optional.of(outage), Optional.empty());
    enqueueThenStart(executor, 1);

    // Two before the outage, the one that met it, and a full three afterwards.
    verify(executor, timeout(20_000).times(6)).handleEvent(any());
    awaitNothingInFlight();
    assertEquals(1, queueService.deadLetterCount());
  }

  /** A stop during an outage must neither wait for the stores nor park what the consumer holds. */
  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(ints = {1, 3})
  @Timeout(30)
  void stoppingDuringAnOutageLeavesTheEventsForTheNextWorker(int events) throws Exception {
    SearchPermissionExecutorService executor = mock(SearchPermissionExecutorService.class);
    var holding = new java.util.concurrent.CountDownLatch(3);
    var outage = new CedarProcessingException("OpenSearch is unavailable");
    when(executor.outage()).thenAnswer(call -> {
      holding.countDown();
      return Optional.of(outage);
    });
    doThrow(outage).when(executor).handleEvent(any());
    doThrow(outage).when(executor).handleEvents(any());
    enqueueThenStart(executor, events);
    assertTrue(holding.await(20, java.util.concurrent.TimeUnit.SECONDS));

    processor.stop();
    processor = null;

    var recovered = new PermissionQueueService(QueueTestConfig.onPort(redis.port()));
    try {
      assertEquals(0, recovered.deadLetterCount());
      recovered.initializeBlockingQueue();
      assertEquals(events, recovered.messageCount());
      assertEquals(0, recovered.inFlightCount());
    } finally {
      recovered.close();
    }
  }

  /** The last attempt meets an outage and the worker stops: the event has not failed for good, so it is not parked. */
  @Test
  @Timeout(30)
  void stoppingDuringAnOutageOnTheLastAttemptParksNothing() throws Exception {
    SearchPermissionExecutorService executor = mock(SearchPermissionExecutorService.class);
    var holding = new java.util.concurrent.CountDownLatch(5);
    var asked = new java.util.concurrent.atomic.AtomicInteger();
    when(executor.outage()).thenAnswer(call -> {
      holding.countDown();
      return asked.incrementAndGet() <= 2 ? Optional.empty()
          : Optional.of(new CedarProcessingException("OpenSearch is unavailable"));
    });
    doThrow(new RuntimeException("indexing blew up")).when(executor).handleEvent(any());
    enqueueThenStart(executor, 1);
    assertTrue(holding.await(20, java.util.concurrent.TimeUnit.SECONDS));

    processor.stop();
    processor = null;

    var recovered = new PermissionQueueService(QueueTestConfig.onPort(redis.port()));
    try {
      recovered.initializeBlockingQueue();
      assertEquals(0, recovered.deadLetterCount());
      assertEquals(1, recovered.messageCount());
    } finally {
      recovered.close();
    }
  }

  /** Queues the events before the consumer starts, so that more than one is claimed as a batch. */
  private void enqueueThenStart(SearchPermissionExecutorService executor, int events) throws Exception {
    redis = EmbeddedRedis.start();
    queueService = new PermissionQueueService(QueueTestConfig.onPort(redis.port()));
    for (int i = 0; i < events; i++) {
      queueService.enqueueEvent(event("artifact-" + i));
    }
    processor = new PermissionQueueProcessor(queueService, executor, TEST_RETRY_DELAY_MILLIS);
    processor.start();
  }

  private void awaitNothingInFlight() throws InterruptedException {
    long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(20);
    while ((queueService.inFlightCount() != 0 || queueService.messageCount() != 0) && System.nanoTime() < deadline) {
      Thread.sleep(10);
    }
    assertEquals(0, queueService.inFlightCount());
  }

  /**
   * Retrying will not make a malformed message parse, so it is parked on the first attempt rather
   * than costing the events behind it three trips through the executor.
   */
  @Test
  void aMessageThatCannotBeParsedIsParkedWithoutRetrying() throws Exception {
    SearchPermissionExecutorService executor = mock(SearchPermissionExecutorService.class);
    startWith(executor);

    try (redis.clients.jedis.Jedis jedis = new redis.clients.jedis.Jedis("127.0.0.1", redis.port())) {
      jedis.rpush(QueueTestConfig.queueName(
          org.metadatacenter.server.queue.util.QueueService.SEARCH_PERMISSION_QUEUE_ID), "not json at all");
    }

    long deadline = System.currentTimeMillis() + 20_000;
    while (queueService.deadLetterCount() == 0 && System.currentTimeMillis() < deadline) {
      Thread.sleep(100);
    }
    assertEquals(1, queueService.deadLetterCount(), "an unparseable message must be kept, not dropped");
    verify(executor, times(0)).handleEvent(any());
  }

  /**
   * Shutdown has to end the loop, not merely ask it to. Asserting that stop() returns proves
   * nothing - it never blocks on the worker thread - so this checks the consumer is actually dead:
   * an event enqueued afterwards, by a producer that outlives the processor, must go unhandled.
   */
  @Test
  @Timeout(30)
  void stopReallyEndsTheConsumer() throws Exception {
    SearchPermissionExecutorService executor = mock(SearchPermissionExecutorService.class);
    startWith(executor);
    // A producer of its own, so closing the processor's service does not take the queue with it
    PermissionQueueService producer = new PermissionQueueService(QueueTestConfig.onPort(redis.port()));

    producer.enqueueEvent(event("before-stop"));
    verify(executor, timeout(20_000)).handleEvent(any());

    processor.stop();
    processor = null; // already stopped; keep @AfterEach from stopping it twice

    producer.enqueueEvent(event("after-stop"));
    verify(executor, times(1)).handleEvent(any());

    try (redis.clients.jedis.Jedis jedis = new redis.clients.jedis.Jedis("127.0.0.1", redis.port())) {
      assertTrue(jedis.llen(QueueTestConfig.queueName(
              org.metadatacenter.server.queue.util.QueueService.SEARCH_PERMISSION_QUEUE_ID)) > 0,
          "the post-stop event should still be sitting on the queue, unconsumed");
    }
    producer.close();
  }

  /**
   * The queue is gone when the consumer starts. It must keep retrying rather than die, and stop()
   * must still return - a shutdown that hangs on an unreachable queue would block the whole
   * application from stopping.
   */
  @Test
  @Timeout(30)
  void anUnreachableQueueSuspendsTheConsumerWithoutKillingItOrShutdown() throws Exception {
    SearchPermissionExecutorService executor = mock(SearchPermissionExecutorService.class);
    CacheServerPersistent offline = QueueTestConfig.onPort(EmbeddedRedis.freePort());
    PermissionQueueService offlineQueue = new PermissionQueueService(offline);
    PermissionQueueProcessor offlineProcessor = new PermissionQueueProcessor(offlineQueue, executor);

    offlineProcessor.start();
    offlineProcessor.stop();
  }
  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
  void aClaimedBatchRemainsDurableUntilEveryProjectionFinishes(boolean stopDuringProjection) throws Exception {
    redis = EmbeddedRedis.start();
    var config = QueueTestConfig.onPort(redis.port());
    queueService = new PermissionQueueService(config);
    for (int i = 0; i < 512; i++) queueService.enqueueEvent(event("batch-" + i));
    var entered = new java.util.concurrent.CountDownLatch(1);
    var release = new java.util.concurrent.CountDownLatch(1);
    var executor = mock(SearchPermissionExecutorService.class);
    org.mockito.Mockito.doAnswer(call -> {
      assertEquals(512, ((List<?>) call.getArgument(0)).size());
      entered.countDown();
      release.await();
      return null;
    }).when(executor).handleEvents(any());
    processor = new PermissionQueueProcessor(queueService, executor, TEST_RETRY_DELAY_MILLIS);
    processor.start();
    try {
      assertTrue(entered.await(10, java.util.concurrent.TimeUnit.SECONDS));
      assertEquals(512, queueService.inFlightCount());
      if (stopDuringProjection) {
        processor.stop();
        processor = null;
        var recovered = new PermissionQueueService(config);
        try {
          recovered.initializeBlockingQueue();
          assertEquals(512, recovered.messageCount());
          assertEquals(0, recovered.inFlightCount());
        } finally {
          recovered.close();
        }
      } else {
        release.countDown();
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(10);
        while (queueService.inFlightCount() != 0 && System.nanoTime() < deadline) Thread.sleep(10);
        assertEquals(0, queueService.inFlightCount());
        assertEquals(0, queueService.deadLetterCount());
      }
    } finally {
      release.countDown();
    }
  }

  @Test
  void failedBatchRetriesIndividuallyAndParksOnlyItsPoisonEvent() throws Exception {
    redis = EmbeddedRedis.start();
    queueService = new PermissionQueueService(QueueTestConfig.onPort(redis.port()));
    queueService.enqueueEvent(event("poison"));
    queueService.enqueueEvent(event("healthy"));
    var executor = mock(SearchPermissionExecutorService.class);
    doThrow(new RuntimeException("batch failed")).when(executor).handleEvents(any());
    doThrow(new RuntimeException("poison failed")).when(executor)
        .handleEvent(argThat(e -> "poison".equals(e.getId())));
    processor = new PermissionQueueProcessor(queueService, executor, TEST_RETRY_DELAY_MILLIS);
    processor.start();
    verify(executor, timeout(10_000)).handleEvent(argThat(e -> "healthy".equals(e.getId())));
    long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(10);
    while (queueService.inFlightCount() != 0 && System.nanoTime() < deadline) Thread.sleep(10);
    assertEquals(0, queueService.inFlightCount());
    assertEquals(1, queueService.deadLetterCount());
    verify(executor, times(3)).handleEvent(argThat(e -> "poison".equals(e.getId())));
    verify(executor).quarantineOutboxEntry(argThat(e -> "poison".equals(e.getId())), argThat(r -> r.contains("poison failed")));
  }

}
