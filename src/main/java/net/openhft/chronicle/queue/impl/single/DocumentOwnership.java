/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.core.Jvm;
import net.openhft.chronicle.core.io.AbstractCloseable;
import net.openhft.chronicle.core.io.ClosedIllegalStateException;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.TimeUnit;

/** A single-threaded handle can be closed by a different thread while its document is live. */
final class DocumentOwnership {
    private final SingleChronicleQueue queue;
    private final AbstractCloseable handle;
    private volatile Thread owner;
    private volatile boolean draining;
    private Runnable deferred;

    DocumentOwnership(SingleChronicleQueue queue, AbstractCloseable handle) {
        this.queue = queue;
        this.handle = handle;
    }

    boolean ownedBy(Thread thread) {
        return owner == thread;
    }

    boolean activeForQueueClose(@Nullable Thread caller) {
        final Thread current = owner;
        return (current != null && current != caller) || draining;
    }

    void begin() {
        // Publish ownership first so a racing closer either sees us or prevents access to the mapped bytes.
        owner = Thread.currentThread();
        if (handle.isClosing() || queue.isCloseInitiated()) {
            end();
            throw new ClosedIllegalStateException(handle.getClass().getSimpleName() + " is closing: " + queue.file());
        }
    }

    void end() {
        owner = null;
        if (draining) {
            final Runnable cleanup;
            synchronized (this) {
                notifyAll();
                cleanup = deferred;
                deferred = null;
            }
            if (cleanup != null) {
                release(cleanup);
                return;
            }
        }
        if (queue.isCloseInitiated())
            queue.onHandleOperationEnded();
    }

    void close(Runnable cleanup) {
        final long timeoutMs = Math.max(100L, queue.timeoutMS);
        final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        synchronized (this) {
            draining = true;
            while (owner != null && owner != Thread.currentThread()) {
                final long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    deferred = cleanup;
                    Jvm.warn().on(handle.getClass(), "Timed out after " + timeoutMs + " ms waiting for an active document. Deferring close.");
                    return;
                }
                try {
                    TimeUnit.NANOSECONDS.timedWait(this, remaining);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    if (owner == null)
                        break;
                    deferred = cleanup;
                    Jvm.warn().on(handle.getClass(), "Interrupted while waiting for an active document. Deferring close.");
                    return;
                }
            }
        }
        release(cleanup);
    }

    private void release(Runnable cleanup) {
        try {
            cleanup.run();
        } finally {
            draining = false;
            if (queue.isCloseInitiated())
                queue.onHandleOperationEnded();
        }
    }
}
