/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.core.io.AbstractCloseable;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.QueueWorkerGroup;
import net.openhft.chronicle.queue.RollCycles;
import net.openhft.chronicle.queue.impl.single.namedtailer.IndexUpdaterFactory;
import net.openhft.chronicle.wire.DocumentContext;
import org.junit.Test;

import java.io.File;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.junit.Assert.*;

public class QueueWorkerGroupTest extends QueueTestCommon {
    private final CountDownLatch paused = new CountDownLatch(1);
    private final CountDownLatch resume = new CountDownLatch(1);

    private static SingleChronicleQueue open(File dir) {
        return SingleChronicleQueueBuilder.binary(dir).rollCycle(RollCycles.FAST_DAILY).testBlockSize().build();
    }

    private void pause() {
        paused.countDown();
        try {
            assertTrue(resume.await(10, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private void timeoutAndRetry(SingleChronicleQueue queue, Consumer<ChronicleQueue> action, Runnable check) throws Exception {
        QueueWorkerGroup group = new QueueWorkerGroup(queue);
        ExecutorService pool = Executors.newSingleThreadExecutor();
        Future<Boolean> worker = pool.submit(() -> group.tryRun(action));
        try {
            assertTrue("worker reached pause", paused.await(5, TimeUnit.SECONDS));
            boolean finished = group.tryClose(20, TimeUnit.MILLISECONDS);
            check.run();
            assertFalse(finished);
            assertFalse(queue.isClosing());
            assertTrue(group.isStopping());
            assertFalse(group.tryRun(q -> fail("late worker admitted")));
            resume.countDown();
            assertTrue(worker.get(5, TimeUnit.SECONDS));
            assertFalse("no deferred close", queue.isClosing());
            assertTrue(group.tryClose(5, TimeUnit.SECONDS));
            assertTrue(queue.isClosed());
            assertFalse(group.tryRun(q -> fail("worker admitted after close")));
        } finally {
            resume.countDown();
            pool.shutdown();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
            queue.close();
        }
    }

    @Test
    public void commitAndReopen() throws Exception {
        File dir = getTmpDir();
        SingleChronicleQueue queue = open(dir);
        timeoutAndRetry(queue, q -> {
            try (ExcerptAppender writer = q.createAppender(); DocumentContext dc = writer.writingDocument()) {
                dc.wire().getValueOut().text("in-flight");
                pause();
            }
        }, () -> assertFalse(queue.isClosing()));
        try (SingleChronicleQueue reopened = open(dir);
             ExcerptAppender writer = reopened.createAppender();
             ExcerptTailer reader = reopened.createTailer()) {
            writer.writeText("after");
            assertEquals("in-flight", reader.readText());
            assertEquals("after", reader.readText());
            assertNull(reader.readText());
        }
    }

    @Test
    public void checkpointIsWrittenBeforeTeardown() throws Exception {
        File dir = getTmpDir();
        SingleChronicleQueue queue = open(dir);
        try (ExcerptAppender writer = queue.createAppender()) {
            writer.writeText("one");
            writer.writeText("two");
        }
        AtomicBoolean armed = new AtomicBoolean();
        timeoutAndRetry(queue, q -> {
            IndexUpdaterFactory.StandardIndexUpdater updater =
                    new IndexUpdaterFactory.StandardIndexUpdater(queue.indexForId("durable")) {
                        @Override
                        public void update(long index) {
                            if (armed.compareAndSet(true, false))
                                pause(); // Inside the real DocumentContext.close(), just before persistent index update.
                            super.update(index);
                        }
                    };
            try (ExcerptTailer tailer = new StoreTailer(queue, queue.pool, updater);
                 DocumentContext dc = tailer.readingDocument()) {
                assertTrue(dc.isPresent());
                assertEquals("one", dc.wire().getValueIn().text());
                armed.set(true);
            }
        }, () -> assertFalse(queue.isClosing()));
        try (SingleChronicleQueue reopened = open(dir); ExcerptTailer reader = reopened.createTailer("durable")) {
            assertEquals("two", reader.readText());
            assertNull(reader.readText());
        }
    }

    @Test
    public void interruptedWaitPreservesInterruptStatusAndRequiresRetry() throws Exception {
        SingleChronicleQueue queue = open(getTmpDir());
        QueueWorkerGroup group = new QueueWorkerGroup(queue);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        Future<Boolean> worker = pool.submit(() -> group.tryRun(q -> {
            try (ExcerptTailer tailer = q.createTailer(); DocumentContext dc = tailer.readingDocument()) {
                assertFalse(dc.isPresent());
                pause();
            }
        }));
        try {
            assertTrue(paused.await(5, TimeUnit.SECONDS));
            CompletableFuture<Thread> closer = new CompletableFuture<>();
            Future<Boolean> interrupted = pool.submit(() -> {
                closer.complete(Thread.currentThread());
                return !group.tryClose(10, TimeUnit.SECONDS) && Thread.currentThread().isInterrupted();
            });
            Thread waiter = closer.get(5, TimeUnit.SECONDS);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (waiter.getState() != Thread.State.TIMED_WAITING && System.nanoTime() < deadline)
                Thread.yield();
            assertEquals(Thread.State.TIMED_WAITING, waiter.getState());
            waiter.interrupt();
            assertTrue(interrupted.get(5, TimeUnit.SECONDS));
            assertFalse(queue.isClosing());
            assertFalse(group.tryRun(q -> fail("late worker admitted")));
            resume.countDown();
            assertTrue(worker.get(5, TimeUnit.SECONDS));
            assertTrue(group.tryClose(5, TimeUnit.SECONDS));
            assertTrue(queue.isClosed());
        } finally {
            resume.countDown();
            pool.shutdown();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
            queue.close();
        }
    }

    @Test
    public void emptyPollerStopsBeforeQueueClose() throws Exception {
        SingleChronicleQueue queue = open(getTmpDir());
        QueueWorkerGroup group = new QueueWorkerGroup(queue);
        ExecutorService pool = Executors.newSingleThreadExecutor();
        Future<Boolean> worker = pool.submit(() -> group.tryRun(q -> {
            try (ExcerptTailer tailer = q.createTailer()) {
                do {
                    try (DocumentContext dc = tailer.readingDocument()) {
                        assertFalse(dc.isPresent());
                    }
                    paused.countDown();
                } while (!group.isStopping());
            }
        }));
        try {
            assertTrue(paused.await(5, TimeUnit.SECONDS));
            assertTrue(group.tryClose(5, TimeUnit.SECONDS));
            assertTrue(worker.get(5, TimeUnit.SECONDS));
            assertTrue(queue.isClosed());
        } finally {
            group.tryClose(0, TimeUnit.MILLISECONDS);
            pool.shutdown();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
            queue.close();
        }
    }

    @Test
    public void aFailedWorkerCannotReleaseAnotherWorker() throws Exception {
        SingleChronicleQueue queue = open(getTmpDir());
        QueueWorkerGroup group = new QueueWorkerGroup(queue);
        ExecutorService pool = Executors.newSingleThreadExecutor();
        Future<Boolean> worker = pool.submit(() -> group.tryRun(q -> {
            try (ExcerptTailer reader = q.createTailer()) {
                pause();
                assertNull(reader.readText());
            }
        }));
        try {
            assertTrue(paused.await(5, TimeUnit.SECONDS));
            try {
                group.tryRun(q -> {
                    try (ExcerptAppender writer = q.createAppender()) {
                        assertFalse(writer.isClosed());
                        throw new IllegalStateException("worker failure");
                    }
                });
                fail("expected failure");
            } catch (IllegalStateException expected) {
                assertEquals("worker failure", expected.getMessage());
            }
            assertFalse(group.tryClose(0, TimeUnit.MILLISECONDS));
            assertFalse(queue.isClosing());
            resume.countDown();
            assertTrue(worker.get(5, TimeUnit.SECONDS));
            assertTrue(group.tryClose(1000, TimeUnit.MILLISECONDS));
            assertTrue(queue.isClosed());
        } finally {
            resume.countDown();
            pool.shutdown();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
            queue.close();
        }
    }

    @Test(timeout = 10000)
    public void workerCanRequestStopWithoutWaitingForItself() {
        SingleChronicleQueue queue = open(getTmpDir());
        QueueWorkerGroup group = new QueueWorkerGroup(queue);
        try {
            assertTrue(group.tryRun(q -> {
                assertFalse(group.tryClose(1, TimeUnit.DAYS));
                assertTrue(group.isStopping());
                assertFalse(group.tryRun(late -> fail("new worker after stop")));
                assertFalse(queue.isClosing());
            }));
            assertFalse(queue.isClosing());
            assertTrue(group.tryClose(0, TimeUnit.MILLISECONDS));
            assertTrue(queue.isClosed());
        } finally {
            queue.close();
        }
    }

    @Test
    public void concurrentAndReentrantCloseCannotClaimEarlySuccess() throws Exception {
        SingleChronicleQueue queue = open(getTmpDir());
        QueueWorkerGroup group = new QueueWorkerGroup(queue);
        AtomicInteger calls = new AtomicInteger();
        AtomicBoolean nestedResult = new AtomicBoolean(true);
        queue.addCloseListener(new AbstractCloseable() {
            @Override
            protected void performClose() {
                calls.incrementAndGet();
                nestedResult.set(group.tryClose(1, TimeUnit.SECONDS));
                pause();
            }
        });
        ExecutorService pool = Executors.newSingleThreadExecutor();
        Future<Boolean> closer = pool.submit(() -> group.tryClose(5, TimeUnit.SECONDS));
        try {
            assertTrue(paused.await(5, TimeUnit.SECONDS));
            assertFalse(nestedResult.get());
            assertFalse(group.tryClose(0, TimeUnit.MILLISECONDS));
            assertFalse(group.tryRun(q -> fail("admitted during physical close")));
            resume.countDown();
            assertTrue(closer.get(5, TimeUnit.SECONDS));
            assertTrue(group.tryClose(0, TimeUnit.MILLISECONDS));
            assertEquals(1, calls.get());
            assertTrue(queue.isClosed());
        } finally {
            resume.countDown();
            pool.shutdown();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
            queue.close();
        }
    }

    @Test
    public void invalidTimeoutDoesNotRequestStop() {
        SingleChronicleQueue queue = open(getTmpDir());
        QueueWorkerGroup group = new QueueWorkerGroup(queue);
        try {
            try {
                group.tryClose(-1, TimeUnit.SECONDS);
                fail("accepted a negative timeout");
            } catch (IllegalArgumentException expected) {
                assertFalse(group.isStopping());
            }
            assertTrue(group.tryRun(q -> assertSame(queue, q)));
            assertTrue(group.tryClose(0, TimeUnit.MILLISECONDS));
        } finally {
            queue.close();
        }
    }
}
