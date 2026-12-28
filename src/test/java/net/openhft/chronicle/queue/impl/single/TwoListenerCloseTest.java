/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.QueueTestCommon;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class TwoListenerCloseTest extends QueueTestCommon {

    public interface Event {
        void mark(String event);
    }

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    @Test
    public void crossCloseMustFailFastRatherThanWaitForEachOther() throws Exception {
        ChronicleQueue[] queues = new ChronicleQueue[2];
        Thread[] threads = new Thread[2];
        CountDownLatch active = new CountDownLatch(2);
        CountDownLatch leaving = new CountDownLatch(2);
        AtomicInteger rejectedCount = new AtomicInteger();
        AtomicReference<Throwable> failure = new AtomicReference<>();

        for (int i = 0; i < 2; i++) {
            final int n = i;
            queues[n] = SingleChronicleQueueBuilder.binary(tmp.newFolder())
                    .testBlockSize()
                    .contextListener(Event.class, w -> {
                        active.countDown();
                        await(active);
                        try {
                            queues[1 - n].close();
                        } catch (IllegalStateException expected) {
                            rejectedCount.incrementAndGet();
                        } finally {
                            leaving.countDown();
                            await(leaving);
                        }
                    })
                    .build();
            threads[n] = new Thread(() -> {
                try (ExcerptAppender writer = queues[n].createAppender()) {
                    writer.writeText("data");
                } catch (Throwable ex) {
                    failure.set(ex);
                }
            }, "QueueCallback-" + n);
            threads[n].setDaemon(true);
        }

        for (Thread t : threads)
            t.start();

        assertTrue("both callbacks started", active.await(5, TimeUnit.SECONDS));
        boolean finished = leaving.await(2, TimeUnit.SECONDS);
        if (!finished) {
            for (Thread t : threads) {
                System.out.println(t + " " + t.getState());
                for (StackTraceElement e : t.getStackTrace())
                    System.out.println(e);
            }
        }
        assertTrue("Cross-queue close deadlock", finished);
        for (Thread t : threads)
            t.join(2000);

        assertNull(failure.get());
        assertEquals(2, rejectedCount.get());
        for (ChronicleQueue q : queues) {
            assertFalse(q.isClosed());
            q.close();
            assertTrue(q.isClosed());
        }
    }

    @Test
    public void closingIdleOtherQueueFromCallbackRemainsAllowed() throws Exception {
        ChronicleQueue idleQueue = SingleChronicleQueueBuilder.binary(tmp.newFolder())
                .testBlockSize()
                .build();
        try (ChronicleQueue activeQueue = SingleChronicleQueueBuilder.binary(tmp.newFolder())
                .testBlockSize()
                .contextListener(Event.class, w -> {
                    idleQueue.close();
                    w.mark("closed-idle");
                })
                .build();
             ExcerptAppender writer = activeQueue.createAppender()) {
            writer.writeText("data");
            assertTrue(idleQueue.isClosed());
        } finally {
            if (!idleQueue.isClosed())
                idleQueue.close();
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(5, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }
}
