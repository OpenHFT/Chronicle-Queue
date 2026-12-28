/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import org.junit.Test;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.Assert.*;

public class BufferedDocumentTestResourcesTest {
    @Test
    public void closesResourceCreatedAfterConstructionWaitTimesOut() throws Exception {
        ExecutorService worker = Executors.newSingleThreadExecutor();
        BufferedDocumentTestResources resources = new BufferedDocumentTestResources(worker);
        CountDownLatch started = new CountDownLatch(1);
        AtomicBoolean closed = new AtomicBoolean();
        Future<?> construction = worker.submit(() -> {
            started.countDown();
            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException expected) {
                // Complete acquisition after teardown has started, as a timed-out factory can do.
            }
            resources.own(() -> {
                assertTrue(worker.isTerminated());
                closed.set(true);
            });
        });
        try {
            assertTrue(started.await(5, TimeUnit.SECONDS));
            assertThrows(TimeoutException.class, () -> construction.get(50, TimeUnit.MILLISECONDS));
            resources.close();
            construction.get(5, TimeUnit.SECONDS);
            assertTrue(closed.get());
        } finally {
            resources.close();
        }
    }

    @Test
    @SuppressWarnings("try")
    public void failedJoinRetainsStorageAndTheOriginalFailure() throws Exception {
        ExecutorService worker = Executors.newSingleThreadExecutor();
        BufferedDocumentTestResources resources = new BufferedDocumentTestResources(worker, 100, TimeUnit.MILLISECONDS);
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean closed = new AtomicBoolean();
        resources.own(() -> {
            assertTrue("Worker must exit before storage closes", worker.isTerminated());
            closed.set(true);
        });
        worker.submit(() -> {
            started.countDown();
            while (release.getCount() != 0) {
                try {
                    release.await();
                } catch (InterruptedException ignored) {
                    // Deliberately refuse termination until the controlling thread releases us.
                }
            }
        });
        try {
            assertTrue(started.await(5, TimeUnit.SECONDS));
            AssertionError body = new AssertionError("original body failure");
            Throwable actual = assertThrows(AssertionError.class, () -> {
                try (BufferedDocumentTestResources ignored = resources) {
                    throw body;
                }
            });
            assertSame(body, actual);
            assertEquals(1, body.getSuppressed().length);
            assertTrue(body.getSuppressed()[0].getMessage().contains("storage retained"));
            assertFalse(closed.get());
        } finally {
            release.countDown();
            worker.shutdownNow();
            assertTrue(worker.awaitTermination(5, TimeUnit.SECONDS));
            resources.close();
        }
        assertTrue(closed.get());
    }

    @Test
    public void interruptedCleanupJoinsBeforeClosingAndRestoresInterrupt() throws Exception {
        ExecutorService worker = Executors.newSingleThreadExecutor();
        BufferedDocumentTestResources resources = new BufferedDocumentTestResources(worker);
        CountDownLatch started = new CountDownLatch(1);
        AtomicBoolean closed = new AtomicBoolean();
        resources.own(() -> {
            assertTrue(worker.isTerminated());
            closed.set(true);
        });
        worker.submit(() -> {
            started.countDown();
            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException expected) {
                Thread.currentThread().interrupt();
            }
        });
        try {
            assertTrue(started.await(5, TimeUnit.SECONDS));
            Thread.currentThread().interrupt();
            resources.close();
            assertTrue(Thread.currentThread().isInterrupted());
            assertTrue(closed.get());
        } finally {
            Thread.interrupted();
            worker.shutdownNow();
            assertTrue(worker.awaitTermination(5, TimeUnit.SECONDS));
            resources.close();
        }
    }

    @Test
    public void midWaitInterruptsKeepFixedDeadlineAndRestoreInterrupt() throws Exception {
        BlockingQueue<Long> waitBudgets = new LinkedBlockingQueue<>();
        ExecutorService worker = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>()) {
            @Override
            public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
                waitBudgets.add(unit.toNanos(timeout));
                return super.awaitTermination(timeout, unit);
            }
        };
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch sawShutdown = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Future<?> task = worker.submit(() -> {
            started.countDown();
            try {
                release.await();
            } catch (InterruptedException expected) {
                sawShutdown.countDown();
                try {
                    release.await();
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            }
        });
        FutureTask<Boolean> shutdown = new FutureTask<>(() ->
                BufferedDocumentTestResources.shutdownAndAwait(worker, TimeUnit.SECONDS.toNanos(5), "worker did not stop"));
        Thread cleaner = new Thread(shutdown, "resources-cleaner");
        try {
            assertTrue(started.await(5, TimeUnit.SECONDS));
            cleaner.start();
            assertTrue(sawShutdown.await(5, TimeUnit.SECONDS));
            Long remaining = waitBudgets.poll(5, TimeUnit.SECONDS);
            assertNotNull("Expected awaitTermination call", remaining);
            for (int i = 0; i < 2; i++) {
                cleaner.interrupt();
                Long nextRemaining = waitBudgets.poll(5, TimeUnit.SECONDS);
                assertNotNull("Interrupted shutdown must continue awaiting", nextRemaining);
                assertTrue("Interruptions must not restart timeout", nextRemaining < remaining);
                assertFalse("Shutdown returned while worker remained alive", shutdown.isDone());
                remaining = nextRemaining;
            }
            release.countDown();
            assertTrue("Helper must report interrupted state", shutdown.get(5, TimeUnit.SECONDS));
            task.get(5, TimeUnit.SECONDS);
        } finally {
            release.countDown();
            worker.shutdownNow();
            cleaner.interrupt();
            cleaner.join(5_000);
            assertFalse("Cleaner thread did not stop", cleaner.isAlive());
            assertTrue(worker.awaitTermination(5, TimeUnit.SECONDS));
        }
    }
}
