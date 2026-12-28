/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.core.threads.InterruptedRuntimeException;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/** Keeps fixture storage alive until every worker has stopped, including after a test timeout. */
final class TestWorkerScope implements AutoCloseable {
    private final List<Thread> workers = new ArrayList<>();
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private final Runnable closeStorage;
    private final long shutdownNanos;
    private volatile boolean stopping;
    private boolean closed;

    TestWorkerScope(Runnable closeStorage) {
        this(closeStorage, TimeUnit.SECONDS.toNanos(5));
    }

    TestWorkerScope(Runnable closeStorage, long shutdownNanos) {
        this.closeStorage = closeStorage;
        this.shutdownNanos = shutdownNanos;
    }

    Thread start(Runnable action) {
        Thread worker = new Thread(() -> {
            try {
                action.run();
            } catch (Throwable thrown) {
                if (!stopping || !(thrown instanceof InterruptedRuntimeException))
                    failure.compareAndSet(null, thrown);
            }
        }, "queue-multiwriter-" + workers.size());
        // A surviving worker fails cleanup; it must not keep a failed test JVM alive indefinitely.
        worker.setDaemon(true);
        workers.add(worker);
        worker.start();
        return worker;
    }

    boolean isStopping() {
        return stopping;
    }

    void awaitCompletion() throws InterruptedException {
        // Eight writers retain all 50,000 records under coverage instrumentation; this is not a throughput limit.
        awaitCompletion(30, TimeUnit.SECONDS);
    }

    void awaitCompletion(long timeout, TimeUnit unit) throws InterruptedException {
        long deadline = System.nanoTime() + unit.toNanos(timeout);
        for (Thread worker : workers) {
            while (worker.isAlive()) {
                checkFailure();
                if (System.nanoTime() >= deadline)
                    throw new AssertionError("Writer did not complete: " + worker + ", state=" + worker.getState());
                worker.join(10);
            }
        }
        checkFailure();
    }

    private void checkFailure() {
        Throwable thrown = failure.get();
        if (thrown != null)
            throw new AssertionError("Queue writer failed", thrown);
    }

    @Override
    public void close() {
        if (closed)
            return;
        stopping = true;
        workers.forEach(Thread::interrupt);
        boolean interrupted = Thread.interrupted();
        long deadline = System.nanoTime() + shutdownNanos;
        try {
            for (Thread worker : workers) {
                while (worker.isAlive() && System.nanoTime() < deadline) {
                    try {
                        TimeUnit.NANOSECONDS.timedJoin(worker, Math.max(1, deadline - System.nanoTime()));
                    } catch (InterruptedException ignored) {
                        interrupted = true;
                    }
                }
            }
            for (Thread worker : workers)
                if (worker.isAlive())
                    throw new AssertionError("Writer still owns fixture storage: " + worker + ", state=" + worker.getState());
            closeStorage.run();
            closed = true;
            checkFailure();
        } finally {
            if (interrupted)
                Thread.currentThread().interrupt();
        }
    }
}
