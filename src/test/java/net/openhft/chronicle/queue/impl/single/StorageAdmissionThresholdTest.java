/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.core.io.IORuntimeException;
import net.openhft.chronicle.core.time.SetTimeProvider;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.rollcycles.TestRollCycles;
import org.junit.Test;

import java.io.File;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.ToLongFunction;

import static org.junit.Assert.*;

/**
 * Verifies the opt-in {@code minFreeDiskSpaceBytes} storage admission threshold for
 * {@link SingleChronicleQueueBuilder} and {@link SingleChronicleQueue}.
 */
public class StorageAdmissionThresholdTest extends QueueTestCommon {

    private static long getMinFreeDiskSpaceBytes(SingleChronicleQueueBuilder builder) {
        try {
            Method m = SingleChronicleQueueBuilder.class.getMethod("minFreeDiskSpaceBytes");
            return (Long) m.invoke(builder);
        } catch (InvocationTargetException e) {
            if (e.getCause() instanceof RuntimeException)
                throw (RuntimeException) e.getCause();
            throw new AssertionError(e.getCause());
        } catch (ReflectiveOperationException e) {
            throw new AssertionError("Missing minFreeDiskSpaceBytes() getter on builder", e);
        }
    }

    private static SingleChronicleQueueBuilder setMinFreeDiskSpaceBytes(SingleChronicleQueueBuilder builder, long bytes) {
        try {
            Method m = SingleChronicleQueueBuilder.class.getMethod("minFreeDiskSpaceBytes", long.class);
            return (SingleChronicleQueueBuilder) m.invoke(builder, bytes);
        } catch (InvocationTargetException e) {
            if (e.getCause() instanceof RuntimeException)
                throw (RuntimeException) e.getCause();
            throw new AssertionError(e.getCause());
        } catch (ReflectiveOperationException e) {
            throw new AssertionError("Missing minFreeDiskSpaceBytes(long) setter on builder", e);
        }
    }

    private static SingleChronicleQueueBuilder setUsableDiskSpaceProvider(SingleChronicleQueueBuilder builder,
                                                                          ToLongFunction<File> provider) {
        try {
            Method m = SingleChronicleQueueBuilder.class.getDeclaredMethod("usableDiskSpaceProvider", ToLongFunction.class);
            m.setAccessible(true);
            return (SingleChronicleQueueBuilder) m.invoke(builder, provider);
        } catch (InvocationTargetException e) {
            if (e.getCause() instanceof RuntimeException)
                throw (RuntimeException) e.getCause();
            throw new AssertionError(e.getCause());
        } catch (ReflectiveOperationException e) {
            throw new AssertionError("Missing usableDiskSpaceProvider hook on builder", e);
        }
    }

    private static long getMinFreeDiskSpaceBytes(SingleChronicleQueue queue) {
        try {
            Method m = SingleChronicleQueue.class.getMethod("minFreeDiskSpaceBytes");
            return (Long) m.invoke(queue);
        } catch (InvocationTargetException e) {
            if (e.getCause() instanceof RuntimeException)
                throw (RuntimeException) e.getCause();
            throw new AssertionError(e.getCause());
        } catch (ReflectiveOperationException e) {
            throw new AssertionError("Missing minFreeDiskSpaceBytes() getter on queue", e);
        }
    }

    private static long invokeDefaultUsableDiskSpace(File target) {
        try {
            Method m = SingleChronicleQueueBuilder.class.getDeclaredMethod("defaultUsableDiskSpace", File.class);
            m.setAccessible(true);
            return (Long) m.invoke(null, target);
        } catch (InvocationTargetException e) {
            if (e.getCause() instanceof RuntimeException)
                throw (RuntimeException) e.getCause();
            throw new AssertionError(e.getCause());
        } catch (ReflectiveOperationException e) {
            throw new AssertionError("Missing defaultUsableDiskSpace(File) helper", e);
        }
    }

    private static int countCq4Files(File dir) {
        String[] files = dir.list((d, name) -> name.endsWith(SingleChronicleQueue.SUFFIX));
        return files == null ? 0 : files.length;
    }

    @Test
    public void builderValidationAndZeroOverheadWhenDisabled() {
        File dir = getTmpDir();
        SingleChronicleQueueBuilder builder = SingleChronicleQueueBuilder.binary(dir);
        assertEquals(0L, getMinFreeDiskSpaceBytes(builder));

        assertThrows(IllegalArgumentException.class, () -> setMinFreeDiskSpaceBytes(builder, -1L));
        assertThrows(IllegalArgumentException.class, () -> setMinFreeDiskSpaceBytes(builder, Long.MIN_VALUE));
        assertEquals(0L, getMinFreeDiskSpaceBytes(builder));

        assertEquals(1024L, getMinFreeDiskSpaceBytes(setMinFreeDiskSpaceBytes(builder, 1024L)));
        assertEquals(0L, getMinFreeDiskSpaceBytes(setMinFreeDiskSpaceBytes(builder, 0L)));

        AtomicInteger spaceQueries = new AtomicInteger();
        SingleChronicleQueueBuilder disabledBuilder = SingleChronicleQueueBuilder.binary(dir);
        setMinFreeDiskSpaceBytes(disabledBuilder, 0L);
        setUsableDiskSpaceProvider(disabledBuilder, f -> {
            spaceQueries.incrementAndGet();
            return 0L;
        });

        try (SingleChronicleQueue queue = disabledBuilder.build();
             ExcerptAppender appender = queue.createAppender();
             ExcerptTailer tailer = queue.createTailer()) {
            assertEquals(0L, getMinFreeDiskSpaceBytes(queue));
            appender.writeText("disabled-admission");
            assertEquals("disabled-admission", tailer.readText());
            assertEquals("Disabled threshold must not query usable disk space", 0, spaceQueries.get());
        }
    }

    @Test
    public void newRollFileRejectedBeforeCreationWhenBelowThresholdAndSucceedsWhenRecovered() {
        File dir = getTmpDir();
        long threshold = 100_000_000L;
        AtomicLong usableBytes = new AtomicLong(threshold - 1L);

        SingleChronicleQueueBuilder builder = SingleChronicleQueueBuilder.binary(dir);
        setMinFreeDiskSpaceBytes(builder, threshold);
        setUsableDiskSpaceProvider(builder, f -> usableBytes.get());

        try (SingleChronicleQueue queue = builder.build();
             ExcerptAppender appender = queue.createAppender();
             ExcerptTailer tailer = queue.createTailer()) {
            assertEquals(threshold, getMinFreeDiskSpaceBytes(queue));

            IORuntimeException ex = assertThrows(IORuntimeException.class, () -> appender.writeText("blocked"));
            assertTrue(ex.getMessage(), ex.getMessage().contains("Insufficient usable disk space"));
            assertTrue(ex.getMessage(), ex.getMessage().contains("new roll file"));
            assertEquals("Rejected roll must not create any .cq4 file", 0, countCq4Files(dir));

            // Exact threshold equality admits roll creation
            usableBytes.set(threshold);
            appender.writeText("admitted-at-threshold");
            assertEquals(1, countCq4Files(dir));
            assertEquals("admitted-at-threshold", tailer.readText());
        }
    }

    @Test
    public void subsequentRollCycleRejectedBeforeFileCreationWhenSpaceDrops() {
        File dir = getTmpDir();
        long threshold = 50_000_000L;
        AtomicLong usableBytes = new AtomicLong(threshold + 10_000_000L);
        SetTimeProvider clock = new SetTimeProvider(TimeUnit.DAYS.toMillis(20_000));

        SingleChronicleQueueBuilder builder = SingleChronicleQueueBuilder.binary(dir)
                .rollCycle(TestRollCycles.TEST_SECONDLY)
                .timeProvider(clock);
        setMinFreeDiskSpaceBytes(builder, threshold);
        setUsableDiskSpaceProvider(builder, f -> usableBytes.get());

        try (SingleChronicleQueue queue = builder.build();
             ExcerptAppender appender = queue.createAppender();
             ExcerptTailer tailer = queue.createTailer()) {
            appender.writeText("cycle-1-ok");
            assertEquals(1, countCq4Files(dir));

            // Advance to next cycle while disk space is below threshold
            clock.advanceMillis(2_000L);
            usableBytes.set(threshold - 1024L);

            IORuntimeException ex = assertThrows(IORuntimeException.class, () -> appender.writeText("cycle-2-blocked"));
            assertTrue(ex.getMessage(), ex.getMessage().contains("Insufficient usable disk space"));
            assertEquals("Blocked cycle roll must not create second .cq4 file", 1, countCq4Files(dir));

            // Recover space and verify second cycle now creates cleanly
            usableBytes.set(threshold + 10_000_000L);
            appender.writeText("cycle-2-ok");
            assertEquals(2, countCq4Files(dir));

            assertEquals("cycle-1-ok", tailer.readText());
            assertEquals("cycle-2-ok", tailer.readText());
        }
    }

    @Test
    public void chunkGrowthInsideRollFileRejectedBeforeFileResize() {
        File dir = getTmpDir();
        long threshold = 64L << 20;
        AtomicLong usableBytes = new AtomicLong(threshold * 2L);
        long blockSize = 256L << 10; // 256 KiB chunks

        char[] chars = new char[40_000];
        Arrays.fill(chars, 'a');
        String payload = new String(chars);

        SingleChronicleQueueBuilder builder = SingleChronicleQueueBuilder.binary(dir)
                .blockSize(blockSize);
        setMinFreeDiskSpaceBytes(builder, threshold);
        setUsableDiskSpaceProvider(builder, f -> usableBytes.get());

        try (SingleChronicleQueue queue = builder.build();
             ExcerptAppender appender = queue.createAppender()) {
            appender.writeText("initial-in-chunk-0");
            File cq4 = appender.currentFile();
            assertNotNull(cq4);
            long sizeAfterChunk0 = cq4.length();
            assertTrue(sizeAfterChunk0 > 0L);

            // Drop usable space below threshold before crossing into chunk 1
            usableBytes.set(threshold - 1L);

            IORuntimeException rejected = null;
            for (int i = 0; i < 20; i++) {
                try {
                    appender.writeText(payload);
                } catch (IORuntimeException e) {
                    rejected = e;
                    break;
                }
            }
            assertNotNull("Expected chunk growth to be rejected with IORuntimeException", rejected);
            assertTrue(rejected.getMessage(), rejected.getMessage().contains("Insufficient usable disk space"));
            assertTrue(rejected.getMessage(), rejected.getMessage().contains("chunk growth"));
            assertEquals("File must not grow when chunk admission is rejected", sizeAfterChunk0, cq4.length());

            // Recover usable space and verify subsequent chunk growth succeeds
            usableBytes.set(threshold * 2L);
            appender.writeText(payload);
            assertTrue("File should grow once usable space recovers", cq4.length() > sizeAfterChunk0);
        }
    }

    @Test
    public void defaultUsableDiskSpaceResolvesNonExistentTargetToParentDirectory() {
        File dir = getTmpDir();
        assertTrue(dir.mkdirs() || dir.exists());
        File nonExistentRoll = new File(dir, "20990101.cq4");
        assertFalse(nonExistentRoll.exists());
        assertTrue(invokeDefaultUsableDiskSpace(nonExistentRoll) > 0L);
    }
}
