/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.bytes.Bytes;
import net.openhft.chronicle.core.OS;
import net.openhft.chronicle.core.io.BackgroundResourceReleaser;
import net.openhft.chronicle.core.io.IOTools;
import net.openhft.chronicle.core.io.ThreadingIllegalStateException;
import net.openhft.chronicle.core.time.SetTimeProvider;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.rollcycles.TestRollCycles;
import org.junit.Test;

import java.io.File;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class InternalAppenderTest extends QueueTestCommon {

    @Test
    public void writesCanContinueAfterAConflictUnderHeldWriteLock() {
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(getTmpDir()).testBlockSize().build();
             StoreAppender appender = (StoreAppender) queue.createAppender()) {
            long index = queue.rollCycle().toIndex(queue.cycle(), 0);
            queue.writeLock().lock();
            try {
                appender.writeBytesInternal(index, Bytes.from("first"));
                appender.writeBytesInternal(index, Bytes.from("first"));
                expectException("index=0x" + Long.toHexString(index) + ", existing length=5, supplied length=7");
                Bytes<?> conflict = Bytes.from("xxchanged").readPosition(2);
                appender.writeBytesInternal(index, conflict);
                assertEquals(2, conflict.readPosition());
                appender.writeBytesInternal(index + 1, Bytes.from("second"));
            } finally {
                queue.writeLock().unlock();
            }
            assertEquals(2, queue.entryCount());
        }
    }

    @Test
    public void retryFromSecondThreadSucceedsWhenCheckDisabled() throws Exception {
        assertSecondThreadRetry(ThreadMode.DISABLED);
    }

    @Test
    public void retryFromSecondThreadSucceedsAfterReset() throws Exception {
        assertSecondThreadRetry(ThreadMode.RESET);
    }

    @Test
    public void retryFromSecondThreadThrowsWhenCheckEnabled() throws Exception {
        assertSecondThreadRetry(ThreadMode.ENABLED);
    }

    @Test
    public void comparisonReleasesOlderRollMappingAndClosesWithAppender() throws Exception {
        File dir = getTmpDir();
        SetTimeProvider time = new SetTimeProvider(1_700_000_000_000L);
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(dir)
                .testBlockSize().rollCycle(TestRollCycles.TEST_SECONDLY).timeProvider(time).build()) {
            ExcerptTailer cached;
            Bytes<?> same = Bytes.allocateElasticOnHeap();
            try (StoreAppender appender = (StoreAppender) queue.createAppender()) {
                appender.writeText("first");
                long firstIndex = appender.lastIndexAppended();
                String oldRollName = appender.currentFile().getName();
                time.advanceMillis(2_000L);
                appender.writeText("second");
                String currentRollName = appender.currentFile().getName();

                try (ExcerptTailer reader = queue.createTailer()) {
                    assertTrue(reader.readBytes(same));
                }
                appender.writeBytes(firstIndex, same);
                BackgroundResourceReleaser.releasePendingResources();

                Field readerField = StoreAppender.class.getDeclaredField("existingIndexReader");
                readerField.setAccessible(true);
                cached = (ExcerptTailer) readerField.get(appender);
                assertNotNull(cached);
                assertFalse(cached.isClosed());

                assertEquals("comparison tailer must release its cycle", Integer.MIN_VALUE, cached.cycle());
                assertEquals(currentRollName, appender.currentFile().getName());
                // Linux also exposes the actual mappings so we can check for leaked references.
                if (OS.isLinux()) {
                    String maps = new String(Files.readAllBytes(Paths.get("/proc/self/maps")), StandardCharsets.UTF_8);
                    Set<String> mapped = new TreeSet<>();
                    for (String line : maps.split("\n")) {
                        if (line.contains(dir.getAbsolutePath()))
                            mapped.add(line.substring(line.lastIndexOf('/') + 1));
                    }
                    assertTrue("expected current roll mapped: " + mapped, mapped.contains(currentRollName));
                    assertFalse("older roll must be released after comparison: " + mapped, mapped.contains(oldRollName));
                }
            } finally {
                same.releaseLast();
            }
            assertTrue("cached comparison tailer must close with appender", cached.isClosed());
        }
    }

    private void assertSecondThreadRetry(ThreadMode mode) throws Exception {
        SetTimeProvider time = new SetTimeProvider(1_700_000_000_000L);
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(getTmpDir())
                .testBlockSize().rollCycle(TestRollCycles.TEST_SECONDLY).timeProvider(time).build();
             StoreAppender appender = (StoreAppender) queue.createAppender()) {
            appender.writeText("a");
            long firstIndex = appender.lastIndexAppended();
            time.advanceMillis(2_000L);
            appender.writeText("b");

            Bytes<?> same = Bytes.allocateElasticOnHeap();
            try {
                try (ExcerptTailer reader = queue.createTailer()) {
                    assertTrue(reader.readBytes(same));
                }
                if (mode == ThreadMode.DISABLED)
                    appender.singleThreadedCheckDisabled(true);
                appender.writeBytes(firstIndex, same);
                if (mode == ThreadMode.RESET)
                    appender.singleThreadedCheckReset();
                same.singleThreadedCheckReset();

                AtomicReference<Throwable> failure = new AtomicReference<>();
                Thread other = new Thread(() -> {
                    try {
                        appender.writeBytes(firstIndex, same);
                    } catch (Throwable t) {
                        failure.set(t);
                    }
                });
                other.start();
                other.join(10_000L);
                assertFalse("worker thread did not finish", other.isAlive());

                if (mode == ThreadMode.ENABLED) {
                    assertNotNull("expected ThreadingIllegalStateException", failure.get());
                    assertTrue("unexpected failure: " + failure.get(),
                            failure.get() instanceof ThreadingIllegalStateException);
                } else {
                    assertNull("unexpected failure: " + failure.get(), failure.get());
                }
            } finally {
                same.releaseLast();
            }
        }
    }

    private enum ThreadMode {
        DISABLED,
        RESET,
        ENABLED
    }

    @Test
    public void replicationTest() throws Exception {
        final File file = Files.createTempDirectory("queue").toFile();
        try (final SingleChronicleQueue queue =
                     SingleChronicleQueueBuilder.single(file).build();
             final InternalAppender appender = (InternalAppender) queue.createAppender()) {
            final long index = queue.rollCycle().toIndex(queue.cycle(), 0);

            // First, we "replicate" a message, using the InternalAppender
            // interface because we need to preserve index numbers.
            appender.writeBytes(index, Bytes.from("Replicated"));

            // Next, a message is written locally by another app (usually a different process).
            try (final SingleChronicleQueue app = SingleChronicleQueueBuilder.single(file).build();
                 final ExcerptAppender appAppender = app.createAppender()) {
                appAppender.writeBytes(Bytes.from("Written locally"));
            }

            // The other app exits, and at some point later we need to start replicating again.

            appender.writeBytes(index + 2, Bytes.from("Replicated 2"));

            // We should have three messages in our queue.
            assertEquals(3, queue.entryCount());

        } finally {
            IOTools.deleteDirWithFiles(file);
        }
    }
}
