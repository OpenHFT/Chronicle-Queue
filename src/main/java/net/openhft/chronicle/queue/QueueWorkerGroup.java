/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue;

import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;

/**
 * Coordinates cooperative shutdown of one queue. Share a single group among all its users.
 * Run each worker loop or finite batch inside {@link #tryRun}, including creation and cleanup of its
 * appenders and tailers. Keep handles on their owning threads and close documents before leaving the callback.
 * <p>
 * Only the group should close the queue. Direct calls to close the queue or another worker's handles bypass
 * this protocol. Already admitted callbacks can still start new documents after shutdown is requested.
 * Polling loops must check {@link #isStopping()} even when the queue is empty.
 */
public final class QueueWorkerGroup {
    private final ChronicleQueue queue;
    private final ReentrantReadWriteLock lifecycle = new ReentrantReadWriteLock();
    private volatile boolean stopping;
    private boolean closed; // guarded by the write lock

    /**
     * Takes responsibility for closing this queue.
     *
     * @param queue an open queue
     */
    public QueueWorkerGroup(ChronicleQueue queue) {
        this.queue = Objects.requireNonNull(queue);
    }

    /**
     * @return true once a caller has requested shutdown, including after a timeout
     */
    public boolean isStopping() {
        return stopping;
    }

    /**
     * Runs the worker synchronously on the calling thread. Exceptions propagate after the worker leaves the group.
     *
     * @param worker a loop or finite batch that finishes all queue access before returning
     * @return true if the worker ran, false if shutdown prevented admission
     */
    public boolean tryRun(Consumer<? super ChronicleQueue> worker) {
        Objects.requireNonNull(worker);
        if (stopping || !lifecycle.readLock().tryLock())
            return false;
        try {
            // Shutdown may have completed between the first check and acquiring the lock.
            if (stopping)
                return false;
            worker.accept(queue);
            return true;
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    /**
     * Permanently stops admission. Waits for admitted workers and concurrent closers, then closes the queue once.
     * The timeout bounds the wait for exclusive access. The underlying queue close may take additional time.
     * A worker may request shutdown but cannot wait for itself.
     *
     * @param timeout non-negative wait, zero for a single attempt
     * @param unit time unit for the wait
     * @return true if queue close has returned, false on timeout, interruption (status preserved), or a call from
     *         inside a worker or queue close. After false, arrange a retry outside the worker.
     * @throws IllegalArgumentException if the timeout is negative
     */
    public boolean tryClose(long timeout, TimeUnit unit) {
        Objects.requireNonNull(unit);
        if (timeout < 0)
            throw new IllegalArgumentException("negative timeout: " + timeout);

        stopping = true;
        if (lifecycle.getReadHoldCount() != 0 || lifecycle.isWriteLockedByCurrentThread())
            return false;
        try {
            if (!lifecycle.writeLock().tryLock(timeout, unit))
                return false;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return false;
        }
        try {
            if (!closed) {
                queue.close();
                closed = true;
            }
            return true;
        } finally {
            lifecycle.writeLock().unlock();
        }
    }
}
