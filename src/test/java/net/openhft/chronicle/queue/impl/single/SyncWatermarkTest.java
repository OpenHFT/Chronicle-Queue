/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.bytes.MappedBytesStore;
import net.openhft.chronicle.bytes.MappedFile;
import net.openhft.chronicle.bytes.SyncMode;
import net.openhft.chronicle.core.io.IORuntimeException;
import net.openhft.chronicle.core.time.SetTimeProvider;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.rollcycles.TestRollCycles;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.Assert.*;

/**
 * Verifies separation between requested sync progress and confirmed durable sync completion
 * across {@link SyncMode#NONE}, {@link SyncMode#ASYNC}, and {@link SyncMode#SYNC}.
 */
public class SyncWatermarkTest extends QueueTestCommon {

    @FunctionalInterface
    private interface SyncHook {
        void sync(MappedBytesStore mbs, MappedFile mappedFile, long position, SyncMode mode) throws IOException;
    }

    private static long invokeLong(SingleChronicleQueue queue, String methodName) {
        try {
            Method m = SingleChronicleQueue.class.getMethod(methodName);
            return (Long) m.invoke(queue);
        } catch (InvocationTargetException e) {
            if (e.getCause() instanceof RuntimeException)
                throw (RuntimeException) e.getCause();
            throw new AssertionError(e.getCause());
        } catch (ReflectiveOperationException e) {
            throw new AssertionError("Missing watermark method " + methodName, e);
        }
    }

    private static long lastRequestedSyncIndex(SingleChronicleQueue queue) {
        return invokeLong(queue, "lastRequestedSyncIndex");
    }

    private static long lastRequestedSyncPosition(SingleChronicleQueue queue) {
        return invokeLong(queue, "lastRequestedSyncPosition");
    }

    private static long lastConfirmedSyncIndex(SingleChronicleQueue queue) {
        return invokeLong(queue, "lastConfirmedSyncIndex");
    }

    private static long lastConfirmedSyncPosition(SingleChronicleQueue queue) {
        return invokeLong(queue, "lastConfirmedSyncPosition");
    }

    private static void invokeDefaultSync(MappedBytesStore mbs, MappedFile mappedFile,
                                          long position, SyncMode mode) throws IOException {
        try {
            Field f = SingleChronicleQueue.class.getDeclaredField("DEFAULT_SYNC_HANDLER");
            f.setAccessible(true);
            Object handler = f.get(null);
            Method m = handler.getClass().getMethod("sync",
                    MappedBytesStore.class, MappedFile.class, long.class, SyncMode.class);
            m.setAccessible(true);
            m.invoke(handler, mbs, mappedFile, position, mode);
        } catch (InvocationTargetException e) {
            if (e.getCause() instanceof IOException)
                throw (IOException) e.getCause();
            if (e.getCause() instanceof RuntimeException)
                throw (RuntimeException) e.getCause();
            throw new AssertionError(e.getCause());
        } catch (ReflectiveOperationException e) {
            throw new AssertionError("Missing DEFAULT_SYNC_HANDLER", e);
        }
    }

    private static void installSyncHook(SingleChronicleQueue queue, SyncHook hook) {
        try {
            Class<?> handlerType = Class.forName(
                    "net.openhft.chronicle.queue.impl.single.SingleChronicleQueue$SyncHandler");
            Object proxy = Proxy.newProxyInstance(
                    handlerType.getClassLoader(),
                    new Class<?>[]{handlerType},
                    (p, method, args) -> {
                        if ("sync".equals(method.getName())) {
                            hook.sync((MappedBytesStore) args[0], (MappedFile) args[1],
                                    (Long) args[2], (SyncMode) args[3]);
                            return null;
                        }
                        return method.invoke(hook, args);
                    });
            Method setter = SingleChronicleQueue.class.getDeclaredMethod("syncHandler", handlerType);
            setter.setAccessible(true);
            setter.invoke(queue, proxy);
        } catch (InvocationTargetException e) {
            if (e.getCause() instanceof RuntimeException)
                throw (RuntimeException) e.getCause();
            throw new AssertionError(e.getCause());
        } catch (ReflectiveOperationException e) {
            throw new AssertionError("Missing syncHandler hook", e);
        }
    }

    @Test
    public void syncModeNoneLeavesRequestedAndConfirmedWatermarksUnset() {
        File dir = getTmpDir();
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(dir)
                .syncMode(SyncMode.NONE)
                .build();
             ExcerptAppender appender = queue.createAppender();
             ExcerptTailer tailer = queue.createTailer()) {
            assertEquals(-1L, lastRequestedSyncIndex(queue));
            assertEquals(-1L, lastConfirmedSyncIndex(queue));
            assertEquals(-1L, lastRequestedSyncPosition(queue));
            assertEquals(-1L, lastConfirmedSyncPosition(queue));

            appender.writeText("none-mode-record");
            appender.sync();
            assertEquals("none-mode-record", tailer.readText());
            tailer.sync();

            assertEquals(-1L, lastRequestedSyncIndex(queue));
            assertEquals(-1L, lastConfirmedSyncIndex(queue));
            assertEquals(-1L, lastRequestedSyncPosition(queue));
            assertEquals(-1L, lastConfirmedSyncPosition(queue));
            assertEquals(-1L, queue.lastIndexMSynced());
        }
    }

    @Test
    public void syncModeAsyncAdvancesRequestedWithoutAdvancingConfirmed() {
        File dir = getTmpDir();
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(dir)
                .syncMode(SyncMode.ASYNC)
                .build();
             ExcerptAppender appender = queue.createAppender()) {
            appender.writeText("async-record");
            long idx = appender.lastIndexAppended();
            long expectedPos = appender.wire().bytes().writePosition();

            appender.sync();

            assertEquals(idx, lastRequestedSyncIndex(queue));
            assertEquals(expectedPos, lastRequestedSyncPosition(queue));
            assertEquals(-1L, lastConfirmedSyncIndex(queue));
            assertEquals(-1L, lastConfirmedSyncPosition(queue));
            assertEquals(-1L, queue.lastIndexMSynced());
        }
    }

    @Test
    public void syncModeSyncTracksRequestedAheadOfConfirmedWhileSyncIsInFlight() throws Exception {
        File dir = getTmpDir();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(dir)
                .syncMode(SyncMode.SYNC)
                .build()) {
            CountDownLatch enteredSync = new CountDownLatch(1);
            CountDownLatch allowSyncToFinish = new CountDownLatch(1);
            long[] indices = new long[2];
            long[] positions = new long[2];
            CountDownLatch firstSynced = new CountDownLatch(1);

            Future<?> writerFuture = executor.submit(() -> {
                try (ExcerptAppender appender = queue.createAppender()) {
                    appender.writeText("first");
                    indices[0] = appender.lastIndexAppended();
                    positions[0] = appender.wire().bytes().writePosition();
                    appender.sync();
                    firstSynced.countDown();

                    installSyncHook(queue, (mbs, mappedFile, position, mode) -> {
                        enteredSync.countDown();
                        try {
                            if (!allowSyncToFinish.await(10, TimeUnit.SECONDS))
                                throw new IOException("Timed out waiting to release sync latch");
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new IOException("Interrupted during sync", e);
                        }
                        invokeDefaultSync(mbs, mappedFile, position, mode);
                    });

                    appender.writeText("second-in-flight");
                    indices[1] = appender.lastIndexAppended();
                    positions[1] = appender.wire().bytes().writePosition();
                    appender.sync();
                }
            });

            assertTrue("first sync should complete", firstSynced.await(10, TimeUnit.SECONDS));
            assertTrue("sync handler should be entered", enteredSync.await(10, TimeUnit.SECONDS));

            long idx1 = indices[0];
            long pos1 = positions[0];
            long idx2 = indices[1];
            long pos2 = positions[1];
            assertTrue(idx2 > idx1);
            assertTrue(pos2 > pos1);

            // While force/msync is still in flight, requested watermark has advanced but confirmed stays at idx1/pos1
            assertEquals(idx2, lastRequestedSyncIndex(queue));
            assertEquals(pos2, lastRequestedSyncPosition(queue));
            assertEquals(idx1, lastConfirmedSyncIndex(queue));
            assertEquals(pos1, lastConfirmedSyncPosition(queue));
            assertEquals(idx1, queue.lastIndexMSynced());

            allowSyncToFinish.countDown();
            writerFuture.get(10, TimeUnit.SECONDS);

            // Once force/msync returns cleanly, confirmed watermark catches up to idx2/pos2
            assertEquals(idx2, lastRequestedSyncIndex(queue));
            assertEquals(pos2, lastRequestedSyncPosition(queue));
            assertEquals(idx2, lastConfirmedSyncIndex(queue));
            assertEquals(pos2, lastConfirmedSyncPosition(queue));
            assertEquals(idx2, queue.lastIndexMSynced());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void failedSyncDoesNotAdvanceConfirmedWatermark() {
        File dir = getTmpDir();
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(dir)
                .syncMode(SyncMode.SYNC)
                .build();
             ExcerptAppender appender = queue.createAppender()) {
            appender.writeText("durable-1");
            long idx1 = appender.lastIndexAppended();
            long pos1 = appender.wire().bytes().writePosition();
            appender.sync();

            AtomicBoolean failNext = new AtomicBoolean(true);
            installSyncHook(queue, (mbs, mappedFile, position, mode) -> {
                if (failNext.get())
                    throw new IOException("Simulated fsync I/O failure");
                invokeDefaultSync(mbs, mappedFile, position, mode);
            });

            appender.writeText("unconfirmed-2");
            long idx2 = appender.lastIndexAppended();
            long pos2 = appender.wire().bytes().writePosition();

            IORuntimeException ex = assertThrows(IORuntimeException.class, appender::sync);
            assertTrue(ex.getCause() instanceof IOException);

            // Requested watermark reflects attempt, confirmed watermark remains at idx1/pos1
            assertEquals(idx2, lastRequestedSyncIndex(queue));
            assertEquals(pos2, lastRequestedSyncPosition(queue));
            assertEquals(idx1, lastConfirmedSyncIndex(queue));
            assertEquals(pos1, lastConfirmedSyncPosition(queue));
            assertEquals(idx1, queue.lastIndexMSynced());

            // Once underlying storage recovers, retry advances confirmed watermark cleanly
            failNext.set(false);
            appender.sync();
            assertEquals(idx2, lastConfirmedSyncIndex(queue));
            assertEquals(pos2, lastConfirmedSyncPosition(queue));
            assertEquals(idx2, queue.lastIndexMSynced());
        }
    }

    @Test
    public void confirmedWatermarkTracksAcrossCycleRollsAndTailerSync() {
        File dir = getTmpDir();
        SetTimeProvider clock = new SetTimeProvider(TimeUnit.DAYS.toMillis(20_000));
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(dir)
                .rollCycle(TestRollCycles.TEST_SECONDLY)
                .timeProvider(clock)
                .syncMode(SyncMode.SYNC)
                .build();
             ExcerptAppender appender = queue.createAppender();
             ExcerptTailer tailer = queue.createTailer()) {
            // Write several messages in cycle 1 so byte position is large
            for (int i = 0; i < 20; i++) {
                appender.writeText("cycle-one-payload-" + i);
            }
            long cycle1Idx = appender.lastIndexAppended();
            long cycle1Pos = appender.wire().bytes().writePosition();
            appender.sync();
            assertEquals(cycle1Idx, lastConfirmedSyncIndex(queue));
            assertEquals(cycle1Pos, lastConfirmedSyncPosition(queue));

            // Roll to next cycle where byte position in the new file starts smaller than cycle1Pos
            clock.advanceMillis(2_000L);
            appender.writeText("cycle-two");
            long cycle2Idx = appender.lastIndexAppended();
            long cycle2Pos = appender.wire().bytes().writePosition();
            assertTrue(cycle2Idx > cycle1Idx);
            assertTrue(cycle2Pos < cycle1Pos);

            appender.sync();
            assertEquals(cycle2Idx, lastRequestedSyncIndex(queue));
            assertEquals(cycle2Pos, lastRequestedSyncPosition(queue));
            assertEquals(cycle2Idx, lastConfirmedSyncIndex(queue));
            assertEquals(cycle2Pos, lastConfirmedSyncPosition(queue));

            // Reading an earlier record and calling tailer.sync() must not regress the confirmed watermark
            assertEquals("cycle-one-payload-0", tailer.readText());
            tailer.sync();
            assertEquals(cycle2Idx, lastConfirmedSyncIndex(queue));
            assertEquals(cycle2Pos, lastConfirmedSyncPosition(queue));
        }
    }
}
