/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.Assert.*;

public class TestWorkerScopeTest {
    @Test
    public void completionTimeoutKeepsStorageAliveUntilWorkersExit() throws Exception {
        AtomicBoolean storageClosed = new AtomicBoolean();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        TestWorkerScope scope = new TestWorkerScope(() -> storageClosed.set(true));
        Thread worker = scope.start(() -> {
            entered.countDown();
            awaitRelease(release);
        });
        try {
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            AssertionError error = assertThrows(AssertionError.class, () -> scope.awaitCompletion(1, TimeUnit.MILLISECONDS));
            assertTrue(error.getMessage().startsWith("Writer did not complete:"));
            assertTrue(worker.isAlive());
            assertFalse(storageClosed.get());
        } finally {
            release.countDown();
            scope.close();
        }
        assertFalse(worker.isAlive());
        assertTrue(storageClosed.get());
    }

    @Test
    public void workerFailureReachesTheTestAndStorageClosesAfterExit() {
        AtomicBoolean storageClosed = new AtomicBoolean();
        AssertionError injected = new AssertionError("writer control");
        AssertionError actual = assertThrows(AssertionError.class, () -> runFailingWorker(injected, storageClosed));
        assertSame(injected, actual.getCause());
        assertTrue(storageClosed.get());
    }

    private static void runFailingWorker(AssertionError injected, AtomicBoolean storageClosed) throws InterruptedException {
        Thread[] worker = new Thread[1];
        try (TestWorkerScope scope = scopeCheckingWorkerExit(worker, storageClosed)) {
            worker[0] = scope.start(() -> { throw injected; });
            scope.awaitCompletion();
        }
    }

    @Test
    public void bodyFailureStopsWorkersBeforeClosingStorage() {
        AtomicBoolean storageClosed = new AtomicBoolean();
        AssertionError injected = new AssertionError("body control");
        AssertionError actual = assertThrows(AssertionError.class, () -> failWithRunningWorker(injected, storageClosed));
        assertSame(injected, actual);
        assertEquals(0, actual.getSuppressed().length);
        assertTrue(storageClosed.get());
    }

    private static void failWithRunningWorker(AssertionError injected, AtomicBoolean storageClosed) throws InterruptedException {
        Thread[] worker = new Thread[1];
        try (TestWorkerScope scope = scopeCheckingWorkerExit(worker, storageClosed)) {
            CountDownLatch entered = new CountDownLatch(1);
            worker[0] = scope.start(() -> {
                entered.countDown();
                awaitInterrupt();
            });
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            throw injected;
        }
    }

    private static TestWorkerScope scopeCheckingWorkerExit(Thread[] worker, AtomicBoolean storageClosed) {
        return new TestWorkerScope(() -> {
            assertFalse(worker[0].isAlive());
            storageClosed.set(true);
        });
    }

    @Test
    public void interruptedCleanupWaitsForWorkerExitAndRestoresInterrupt() throws Exception {
        AtomicBoolean storageClosed = new AtomicBoolean();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch interrupted = new CountDownLatch(1);
        CountDownLatch allowExit = new CountDownLatch(1);
        TestWorkerScope scope = new TestWorkerScope(() -> storageClosed.set(true));
        Thread worker = scope.start(() -> {
            entered.countDown();
            awaitInterrupt();
            interrupted.countDown();
            awaitRelease(allowExit);
        });
        FutureTask<Boolean> cleanup = new FutureTask<>(() -> {
            Thread.currentThread().interrupt();
            scope.close();
            return Thread.currentThread().isInterrupted();
        });
        Thread cleaner = new Thread(cleanup, "multiwriter-cleanup-control");
        try {
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            cleaner.start();
            assertTrue(interrupted.await(5, TimeUnit.SECONDS));
            assertFalse(cleanup.isDone());
            assertFalse(storageClosed.get());
            allowExit.countDown();
            assertTrue(cleanup.get(5, TimeUnit.SECONDS));
            assertFalse(worker.isAlive());
            assertTrue(storageClosed.get());
        } finally {
            allowExit.countDown();
            cleaner.join(5_000);
            scope.close();
        }
    }

    @Test
    public void survivingWorkerRetainsStorageAndFailsCleanup() throws Exception {
        AtomicBoolean storageClosed = new AtomicBoolean();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch allowExit = new CountDownLatch(1);
        TestWorkerScope scope = new TestWorkerScope(() -> storageClosed.set(true), TimeUnit.MILLISECONDS.toNanos(100));
        Thread worker = scope.start(() -> {
            entered.countDown();
            awaitRelease(allowExit);
        });
        try {
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            AssertionError error = assertThrows(AssertionError.class, scope::close);
            assertTrue(error.getMessage().startsWith("Writer still owns fixture storage:"));
            assertTrue(worker.isAlive());
            assertFalse(storageClosed.get());
        } finally {
            allowExit.countDown();
            worker.join(5_000);
            scope.close();
        }
        assertTrue(storageClosed.get());
    }

    private static void awaitInterrupt() {
        try {
            new CountDownLatch(1).await();
        } catch (InterruptedException expected) {
            // The worker has accepted the scope's shutdown request.
        }
    }

    private static void awaitRelease(CountDownLatch allowExit) {
        boolean released = false;
        while (!released) {
            try {
                released = allowExit.await(5, TimeUnit.SECONDS);
                assertTrue("Control did not release worker", released);
            } catch (InterruptedException ignored) {
                // Model a worker whose native operation cannot finish merely because it was interrupted.
            }
        }
    }
}
