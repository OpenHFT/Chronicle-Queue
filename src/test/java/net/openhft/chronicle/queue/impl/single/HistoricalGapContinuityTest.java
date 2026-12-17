/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.bytes.BytesUtil;
import net.openhft.chronicle.core.Jvm;
import net.openhft.chronicle.core.OS;
import net.openhft.chronicle.core.io.BackgroundResourceReleaser;
import net.openhft.chronicle.core.onoes.ExceptionKey;
import net.openhft.chronicle.core.onoes.LogLevel;
import net.openhft.chronicle.core.time.SetTimeProvider;
import net.openhft.chronicle.core.values.LongValue;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.RollCycles;
import net.openhft.chronicle.queue.TailerState;
import net.openhft.chronicle.wire.DocumentContext;
import net.openhft.chronicle.wire.Wires;
import org.junit.Assume;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static java.nio.file.StandardCopyOption.REPLACE_EXISTING;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class HistoricalGapContinuityTest extends QueueTestCommon {

    private static final long DAY_MS = RollCycles.FAST_DAILY.lengthInMillis();
    private static final long INITIAL_EPOCH_MS = 18_000L * DAY_MS;

    @Test
    public void readOnlyTailerCrossesUnsealedHistoricalRollAndDeletedInteriorRollWithSingleWarning() throws IOException {
        Assume.assumeFalse(OS.isWindows());
        final File dir = getTmpDir();
        final SetTimeProvider clock = new SetTimeProvider(INITIAL_EPOCH_MS);
        final Path snapshot = dir.toPath().resolve("unsealed-first.snapshot");
        final Path[] rolls = new Path[3];
        final long firstRecordIndex;
        final long cycle2FirstIndex;
        final long nextHeaderOffset;

        try (SingleChronicleQueue q = open(dir, clock, false, 2_000L);
             ExcerptAppender writer = q.createAppender()) {
            writer.writeText("0-a");
            firstRecordIndex = writer.lastIndexAppended();
            final StoreAppender sa = (StoreAppender) writer;
            final long start = sa.store.writePosition();
            final long end = start + Integer.BYTES + Wires.lengthOf(sa.wire().bytes().readInt(start));
            nextHeaderOffset = end + BytesUtil.padOffset(end);
            rolls[0] = writer.currentFile().toPath();
            Files.copy(rolls[0], snapshot);
            assertEquals(Wires.NOT_INITIALIZED, readIntAt(snapshot, nextHeaderOffset));

            clock.advanceMillis(DAY_MS);
            writer.writeText("1-a");
            rolls[1] = writer.currentFile().toPath();

            clock.advanceMillis(DAY_MS);
            writer.writeText("2-a");
            cycle2FirstIndex = writer.lastIndexAppended();
            writer.writeText("2-b");
            rolls[2] = writer.currentFile().toPath();
        }
        BackgroundResourceReleaser.releasePendingResources();

        // Restore unsealed cycle 0 (no EOF) and delete interior cycle 1 while retaining cycle 2.
        Files.copy(snapshot, rolls[0], REPLACE_EXISTING);
        Files.delete(snapshot);
        Files.delete(rolls[1]);

        final long skippedStart = firstRecordIndex + 1;
        final int fromCycle = RollCycles.FAST_DAILY.toCycle(skippedStart);
        final int resumeCycle = RollCycles.FAST_DAILY.toCycle(cycle2FirstIndex);
        final String expectedWarning = expectedGapWarning(
                fromCycle, skippedStart, resumeCycle, cycle2FirstIndex, "unsealed or incomplete historical cycle");

        final Map<ExceptionKey, Integer> events = captureEvents(() -> {
            try (SingleChronicleQueue q = open(dir, clock, true, 2_000L);
                 ExcerptTailer tailer = q.createTailer()) {
                assertEquals("0-a", tailer.readText());
                assertEquals("2-a", tailer.readText());
                assertEquals(cycle2FirstIndex, tailer.lastReadIndex());
                assertEquals("2-b", tailer.readText());
                assertNull(tailer.readText());
                assertNull(tailer.readText());
            }
        });
        assertSingleGapWarning(events, expectedWarning);
    }

    @Test
    public void ordinaryTailerCrossesIncompleteRecordInHistoricalRollWithSingleWarning() throws IOException {
        Assume.assumeFalse(OS.isWindows());
        final File dir = getTmpDir();
        final SetTimeProvider clock = new SetTimeProvider(INITIAL_EPOCH_MS);
        final Path[] rolls = new Path[2];
        final long firstRecordIndex;
        final long cycle1FirstIndex;
        final long nextHeaderOffset;

        try (SingleChronicleQueue q = open(dir, clock, false, 2_000L);
             ExcerptAppender writer = q.createAppender()) {
            writer.writeText("0-a");
            firstRecordIndex = writer.lastIndexAppended();
            final StoreAppender sa = (StoreAppender) writer;
            final long start = sa.store.writePosition();
            final long end = start + Integer.BYTES + Wires.lengthOf(sa.wire().bytes().readInt(start));
            nextHeaderOffset = end + BytesUtil.padOffset(end);
            rolls[0] = writer.currentFile().toPath();

            clock.advanceMillis(DAY_MS);
            writer.writeText("1-a");
            cycle1FirstIndex = writer.lastIndexAppended();
            rolls[1] = writer.currentFile().toPath();
        }
        BackgroundResourceReleaser.releasePendingResources();

        // Overwrite the EOF marker at the end of cycle 0 with an incomplete record header.
        writeIntAt(rolls[0], nextHeaderOffset, Wires.NOT_COMPLETE | 16);

        final long skippedStart = firstRecordIndex + 1;
        final int fromCycle = RollCycles.FAST_DAILY.toCycle(skippedStart);
        final int resumeCycle = RollCycles.FAST_DAILY.toCycle(cycle1FirstIndex);
        final String expectedWarning = expectedGapWarning(
                fromCycle, skippedStart, resumeCycle, cycle1FirstIndex, "unsealed or incomplete historical cycle");

        final Map<ExceptionKey, Integer> events = captureEvents(() -> {
            try (SingleChronicleQueue q = open(dir, clock, false, 2_000L);
                 ExcerptTailer tailer = q.createTailer()) {
                assertEquals("0-a", tailer.readText());
                assertEquals("1-a", tailer.readText());
                assertEquals(cycle1FirstIndex, tailer.lastReadIndex());
                assertNull(tailer.readText());
            }
        });
        assertSingleGapWarning(events, expectedWarning);
    }

    @Test
    public void namedTailerCrossesDeletedInteriorHistoricalRollWithSingleWarning() throws IOException {
        final File dir = getTmpDir();
        final SetTimeProvider clock = new SetTimeProvider(INITIAL_EPOCH_MS);
        final Path[] rolls = new Path[3];
        final long checkpoint;
        final long cycle2FirstIndex;

        try (SingleChronicleQueue q = open(dir, clock, false, 2_000L);
             ExcerptAppender writer = q.createAppender()) {
            for (int i = 0; i < rolls.length; i++) {
                if (i > 0)
                    clock.advanceMillis(DAY_MS);
                writer.writeText(i + "-a");
                writer.writeText(i + "-b");
                rolls[i] = writer.currentFile().toPath();
            }
            cycle2FirstIndex = RollCycles.FAST_DAILY.toIndex(RollCycles.FAST_DAILY.toCycle(writer.lastIndexAppended()), 0);
            try (ExcerptTailer tailer = q.createTailer("billing")) {
                assertEquals("0-a", tailer.readText());
                assertEquals("0-b", tailer.readText());
                assertEquals("1-a", tailer.readText());
                checkpoint = tailer.index();
            }
        }
        BackgroundResourceReleaser.releasePendingResources();

        Files.delete(rolls[1]);

        final int fromCycle = RollCycles.FAST_DAILY.toCycle(checkpoint);
        final int resumeCycle = RollCycles.FAST_DAILY.toCycle(cycle2FirstIndex);
        final String expectedWarning = expectedGapWarning(
                fromCycle, checkpoint, resumeCycle, cycle2FirstIndex, "missing historical cycle");

        final Map<ExceptionKey, Integer> events = captureEvents(() -> {
            try (SingleChronicleQueue q = open(dir, clock, false, 2_000L);
                 ExcerptTailer tailer = q.createTailer("billing")) {
                assertEquals("2-a", tailer.readText());
                assertEquals(cycle2FirstIndex, tailer.lastReadIndex());
            }
            try (SingleChronicleQueue q = open(dir, clock, false, 2_000L);
                 ExcerptTailer tailer = q.createTailer("billing")) {
                assertEquals("2-b", tailer.readText());
                assertNull(tailer.readText());
            }
        });
        assertSingleGapWarning(events, expectedWarning);
        assertTrue("deleted roll must stay deleted", Files.notExists(rolls[1]));
    }

    @Test
    public void namedTailerDoesNotSkipUnreadableHistoricalRollOrAdvanceCheckpoint() throws IOException {
        Assume.assumeFalse(OS.isWindows());
        final File dir = getTmpDir();
        final SetTimeProvider clock = new SetTimeProvider(INITIAL_EPOCH_MS);
        final Path[] rolls = new Path[3];
        final long checkpoint;

        try (SingleChronicleQueue q = open(dir, clock, false, 2_000L);
             ExcerptAppender writer = q.createAppender()) {
            for (int i = 0; i < rolls.length; i++) {
                if (i > 0)
                    clock.advanceMillis(DAY_MS);
                writer.writeText(i + "-a");
                writer.writeText(i + "-b");
                rolls[i] = writer.currentFile().toPath();
            }
            try (ExcerptTailer tailer = q.createTailer("billing")) {
                assertEquals("0-a", tailer.readText());
                assertEquals("0-b", tailer.readText());
                assertEquals("1-a", tailer.readText());
                checkpoint = tailer.index();
            }
        }
        BackgroundResourceReleaser.releasePendingResources();

        final Set<PosixFilePermission> originalPerms = Files.getPosixFilePermissions(rolls[1]);
        final int checkpointCycle = RollCycles.FAST_DAILY.toCycle(checkpoint);
        try {
            Files.setPosixFilePermissions(rolls[1], PosixFilePermissions.fromString("---------"));
            Assume.assumeFalse("Skipping permission-denied test when chmod 000 remains readable (e.g. root)",
                    Files.isReadable(rolls[1]));
            assertFalse(Files.isReadable(rolls[1]));

            final Map<ExceptionKey, Integer> failureEvents = captureEvents(() -> {
                try (SingleChronicleQueue q = open(dir, clock, false, 2_000L)) {
                    Throwable observedFailure = null;
                    try (ExcerptTailer tailer = q.createTailer("billing")) {
                        try (DocumentContext dc = tailer.readingDocument()) {
                            if (dc.isPresent()) {
                                fail("Must not skip unreadable historical roll; unexpectedly read: "
                                        + dc.wire().getValueIn().text());
                            }
                        }
                    } catch (Throwable t) {
                        observedFailure = t;
                    }
                    assertNotNull("Expected I/O failure when roll 1 is unreadable", observedFailure);
                    assertTrue("Expected IOException cause, got: " + observedFailure,
                            observedFailure instanceof IOException);
                    final long persistedCheckpoint;
                    try (LongValue persisted = q.indexForId("billing")) {
                        persistedCheckpoint = persisted.getVolatileValue();
                    }
                    assertEquals("Persisted checkpoint must remain unchanged in roll 1",
                            checkpoint, persistedCheckpoint);
                    assertEquals("Persisted checkpoint cycle must remain in roll 1",
                            checkpointCycle, RollCycles.FAST_DAILY.toCycle(persistedCheckpoint));
                }
            });
            assertEquals("Temporary I/O failure must not emit historical gap warning",
                    0, countGapWarnings(failureEvents));
            BackgroundResourceReleaser.releasePendingResources();
        } finally {
            Files.setPosixFilePermissions(rolls[1], originalPerms);
        }

        final Map<ExceptionKey, Integer> recoveryEvents = captureEvents(() -> {
            try (SingleChronicleQueue q = open(dir, clock, false, 2_000L);
                 ExcerptTailer tailer = q.createTailer("billing")) {
                assertEquals("1-b", tailer.readText());
                assertEquals("2-a", tailer.readText());
                assertEquals("2-b", tailer.readText());
                assertNull(tailer.readText());
            }
        });
        assertEquals(0, countGapWarnings(recoveryEvents));
    }

    @Test
    public void readOnlyTailerDoesNotSkipUnreadableHistoricalRoll() throws IOException {
        Assume.assumeFalse(OS.isWindows());
        final File dir = getTmpDir();
        final SetTimeProvider clock = new SetTimeProvider(INITIAL_EPOCH_MS);
        final Path[] rolls = new Path[3];

        try (SingleChronicleQueue q = open(dir, clock, false, 2_000L);
             ExcerptAppender writer = q.createAppender()) {
            for (int i = 0; i < rolls.length; i++) {
                if (i > 0)
                    clock.advanceMillis(DAY_MS);
                writer.writeText(i + "-a");
                writer.writeText(i + "-b");
                rolls[i] = writer.currentFile().toPath();
            }
        }
        BackgroundResourceReleaser.releasePendingResources();

        final Set<PosixFilePermission> originalPerms = Files.getPosixFilePermissions(rolls[1]);
        try {
            Files.setPosixFilePermissions(rolls[1], PosixFilePermissions.fromString("---------"));
            Assume.assumeFalse("Skipping permission-denied test when chmod 000 remains readable (e.g. root)",
                    Files.isReadable(rolls[1]));

            final Map<ExceptionKey, Integer> failureEvents = captureEvents(() -> {
                try (SingleChronicleQueue q = open(dir, clock, true, 2_000L);
                     ExcerptTailer tailer = q.createTailer()) {
                    assertEquals("0-a", tailer.readText());
                    assertEquals("0-b", tailer.readText());
                    Throwable observedFailure = null;
                    try (DocumentContext dc = tailer.readingDocument()) {
                        if (dc.isPresent()) {
                            fail("Must not skip unreadable historical roll; unexpectedly read: "
                                    + dc.wire().getValueIn().text());
                        }
                    } catch (Throwable t) {
                        observedFailure = t;
                    }
                    assertNotNull("Expected I/O failure when advancing to unreadable roll 1", observedFailure);
                    assertTrue("Expected IOException cause, got: " + observedFailure,
                            observedFailure instanceof IOException);
                }
            });
            assertEquals(0, countGapWarnings(failureEvents));
            BackgroundResourceReleaser.releasePendingResources();
        } finally {
            Files.setPosixFilePermissions(rolls[1], originalPerms);
        }

        final Map<ExceptionKey, Integer> recoveryEvents = captureEvents(() -> {
            try (SingleChronicleQueue q = open(dir, clock, true, 2_000L);
                 ExcerptTailer tailer = q.createTailer()) {
                assertEquals("0-a", tailer.readText());
                assertEquals("0-b", tailer.readText());
                assertEquals("1-a", tailer.readText());
                assertEquals("1-b", tailer.readText());
                assertEquals("2-a", tailer.readText());
                assertEquals("2-b", tailer.readText());
                assertNull(tailer.readText());
            }
        });
        assertEquals(0, countGapWarnings(recoveryEvents));
    }

    @Test
    public void readOnlyTailerSkipsZeroByteUninitialisedHistoricalRollWithoutLongWait() throws IOException {
        Assume.assumeFalse(OS.isWindows());
        final File dir = getTmpDir();
        final SetTimeProvider clock = new SetTimeProvider(INITIAL_EPOCH_MS);
        final Path[] rolls = new Path[3];
        final long cycle1FirstIndex;
        final long cycle2FirstIndex;

        try (SingleChronicleQueue q = open(dir, clock, false, 5_000L);
             ExcerptAppender writer = q.createAppender()) {
            writer.writeText("0-a");
            rolls[0] = writer.currentFile().toPath();

            clock.advanceMillis(DAY_MS);
            writer.writeText("1-a");
            cycle1FirstIndex = writer.lastIndexAppended();
            rolls[1] = writer.currentFile().toPath();

            clock.advanceMillis(DAY_MS);
            writer.writeText("2-a");
            cycle2FirstIndex = writer.lastIndexAppended();
            writer.writeText("2-b");
            rolls[2] = writer.currentFile().toPath();
        }
        BackgroundResourceReleaser.releasePendingResources();

        // Replace interior historical roll with a 0-byte uninitialised file.
        Files.delete(rolls[1]);
        Files.createFile(rolls[1]);
        assertEquals(0L, Files.size(rolls[1]));

        final int fromCycle = RollCycles.FAST_DAILY.toCycle(cycle1FirstIndex);
        final int resumeCycle = RollCycles.FAST_DAILY.toCycle(cycle2FirstIndex);
        final String expectedWarning = expectedGapWarning(
                fromCycle, cycle1FirstIndex, resumeCycle, cycle2FirstIndex, "uninitialised historical cycle");

        final long startNs = System.nanoTime();
        final Map<ExceptionKey, Integer> events = captureEvents(() -> {
            try (SingleChronicleQueue q = open(dir, clock, true, 5_000L);
                 ExcerptTailer tailer = q.createTailer()) {
                assertEquals("0-a", tailer.readText());
                assertEquals("2-a", tailer.readText());
                assertEquals(cycle2FirstIndex, tailer.lastReadIndex());
                assertEquals("2-b", tailer.readText());
                assertNull(tailer.readText());
                assertNull(tailer.readText());
            }
        });
        final long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
        assertTrue("Expected prompt skip across uninitialised historical roll without 5s wait, took " + elapsedMs + " ms",
                elapsedMs < 2_500L);
        assertEquals("Read-only scan must not grow the 0-byte historical file", 0L, Files.size(rolls[1]));
        assertSingleGapWarning(events, expectedWarning);
    }

    @Test
    public void ordinaryTailerSkipsNotCompleteUninitialisedHistoricalRollWithoutLongWait() throws IOException {
        Assume.assumeFalse(OS.isWindows());
        final File dir = getTmpDir();
        final SetTimeProvider clock = new SetTimeProvider(INITIAL_EPOCH_MS);
        final Path[] rolls = new Path[3];
        final long cycle1FirstIndex;
        final long cycle2FirstIndex;

        try (SingleChronicleQueue q = open(dir, clock, false, 5_000L);
             ExcerptAppender writer = q.createAppender()) {
            writer.writeText("0-a");
            rolls[0] = writer.currentFile().toPath();

            clock.advanceMillis(DAY_MS);
            writer.writeText("1-a");
            cycle1FirstIndex = writer.lastIndexAppended();
            rolls[1] = writer.currentFile().toPath();

            clock.advanceMillis(DAY_MS);
            writer.writeText("2-a");
            cycle2FirstIndex = writer.lastIndexAppended();
            rolls[2] = writer.currentFile().toPath();
        }
        BackgroundResourceReleaser.releasePendingResources();

        // Mark interior historical roll's first header as NOT_COMPLETE.
        writeIntAt(rolls[1], 0L, Wires.NOT_COMPLETE);

        final int fromCycle = RollCycles.FAST_DAILY.toCycle(cycle1FirstIndex);
        final int resumeCycle = RollCycles.FAST_DAILY.toCycle(cycle2FirstIndex);
        final String expectedWarning = expectedGapWarning(
                fromCycle, cycle1FirstIndex, resumeCycle, cycle2FirstIndex, "uninitialised historical cycle");

        final long startNs = System.nanoTime();
        final Map<ExceptionKey, Integer> events = captureEvents(() -> {
            try (SingleChronicleQueue q = open(dir, clock, false, 5_000L);
                 ExcerptTailer tailer = q.createTailer()) {
                assertEquals("0-a", tailer.readText());
                assertEquals("2-a", tailer.readText());
                assertEquals(cycle2FirstIndex, tailer.lastReadIndex());
                assertNull(tailer.readText());
            }
        });
        final long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
        assertTrue("Expected prompt skip across NOT_COMPLETE historical roll without 5s wait, took " + elapsedMs + " ms",
                elapsedMs < 2_500L);
        assertSingleGapWarning(events, expectedWarning);
    }

    @Test
    public void uninitialisedLastCycleWithNoSuccessorPreservesEndOfCycleWithoutRepeatedLongWaits() throws IOException {
        Assume.assumeFalse(OS.isWindows());
        final File dir = getTmpDir();
        final SetTimeProvider clock = new SetTimeProvider(INITIAL_EPOCH_MS);
        final Path[] rolls = new Path[2];

        try (SingleChronicleQueue q = open(dir, clock, false, 400L);
             ExcerptAppender writer = q.createAppender()) {
            writer.writeText("0-a");
            rolls[0] = writer.currentFile().toPath();

            clock.advanceMillis(DAY_MS);
            writer.writeText("1-a");
            rolls[1] = writer.currentFile().toPath();
        }
        BackgroundResourceReleaser.releasePendingResources();

        // Leave the newest/last cycle uninitialised with no retained successor.
        Files.delete(rolls[1]);
        Files.createFile(rolls[1]);

        final Map<ExceptionKey, Integer> events = captureEvents(() -> {
            try (SingleChronicleQueue q = open(dir, clock, true, 400L);
                 ExcerptTailer tailer = q.createTailer()) {
                assertEquals("0-a", tailer.readText());
                // First poll observes the uninitialised last cycle and preserves END_OF_CYCLE without warning.
                assertNull(tailer.readText());
                assertEquals(TailerState.END_OF_CYCLE, tailer.state());

                // Subsequent polls on the unchanged uninitialised last cycle must return promptly without waiting again.
                final long startNs = System.nanoTime();
                for (int i = 0; i < 5; i++) {
                    assertNull(tailer.readText());
                    assertEquals(TailerState.END_OF_CYCLE, tailer.state());
                }
                final long repeatMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
                assertTrue("Repeated polls on unchanged uninitialised cycle should not block, took " + repeatMs + " ms",
                        repeatMs < 350L);
            }
        });
        assertEquals(0, countGapWarnings(events));
    }

    @Test
    public void liveIncompleteRecordInActiveCycleRemainsPollableWithoutWarning() {
        // Control pin: live incomplete record in active last cycle stays pollable until commit with no warning.
        final File dir = getTmpDir();
        final SetTimeProvider clock = new SetTimeProvider(INITIAL_EPOCH_MS);

        final Map<ExceptionKey, Integer> events = captureEvents(() -> {
            try (SingleChronicleQueue q = open(dir, clock, false, 500L);
                 ExcerptAppender writer = q.createAppender();
                 ExcerptTailer tailer = q.createTailer()) {
                writer.writeText("prior");
                assertEquals("prior", tailer.readText());

                try (DocumentContext writing = writer.writingDocument()) {
                    writing.wire().getValueOut().text("pending-live");
                    for (int i = 0; i < 5; i++) {
                        try (DocumentContext reading = tailer.readingDocument()) {
                            assertFalse(reading.isPresent());
                        }
                    }
                }
                assertEquals("pending-live", tailer.readText());
                assertNull(tailer.readText());
            }
        });
        assertEquals(0, countGapWarnings(events));
    }

    @Test
    public void deletingOnlyOlderCycleBeforeCurrentPositionEmitsNoWarning() throws IOException {
        // Control pin: deleting only older rolls before current position emits no warning.
        Assume.assumeFalse(OS.isWindows());
        final File dir = getTmpDir();
        final SetTimeProvider clock = new SetTimeProvider(INITIAL_EPOCH_MS);
        final Path[] rolls = new Path[3];
        final long cycle1SecondIndex;

        try (SingleChronicleQueue q = open(dir, clock, false, 1_000L);
             ExcerptAppender writer = q.createAppender()) {
            for (int i = 0; i < rolls.length; i++) {
                if (i > 0)
                    clock.advanceMillis(DAY_MS);
                writer.writeText(i + "-a");
                writer.writeText(i + "-b");
                rolls[i] = writer.currentFile().toPath();
            }
            try (ExcerptTailer named = q.createTailer("steady")) {
                assertEquals("0-a", named.readText());
                assertEquals("0-b", named.readText());
                assertEquals("1-a", named.readText());
                cycle1SecondIndex = named.index();
            }
        }
        BackgroundResourceReleaser.releasePendingResources();

        Files.delete(rolls[0]);

        final Map<ExceptionKey, Integer> events = captureEvents(() -> {
            try (SingleChronicleQueue q = open(dir, clock, false, 1_000L);
                 ExcerptTailer named = q.createTailer("steady")) {
                assertEquals("1-b", named.readText());
                assertEquals("2-a", named.readText());
                assertEquals("2-b", named.readText());
                assertNull(named.readText());
            }
            try (SingleChronicleQueue q = open(dir, clock, true, 1_000L);
                 ExcerptTailer readOnlyTailer = q.createTailer()) {
                assertTrue(readOnlyTailer.moveToIndex(cycle1SecondIndex));
                assertEquals("1-b", readOnlyTailer.readText());
                assertEquals("2-a", readOnlyTailer.readText());
                assertEquals("2-b", readOnlyTailer.readText());
                assertNull(readOnlyTailer.readText());
            }
        });
        assertEquals(0, countGapWarnings(events));
    }

    @Test
    public void explicitToEndOnEmptyQueueCancelsMissingCheckpoint() throws IOException {
        final File dir = getTmpDir();
        final SetTimeProvider clock = new SetTimeProvider(INITIAL_EPOCH_MS);
        final long checkpoint = RollCycles.FAST_DAILY.toIndex(0, 1);
        try (SingleChronicleQueue queue = open(dir, clock, false, 2_000L)) {
            restoreCheckpoint(queue, "billing", checkpoint);
        }

        try (SingleChronicleQueue queue = open(dir, clock, false, 2_000L);
             ExcerptTailer reader = queue.createTailer("billing");
             ExcerptAppender writer = queue.createAppender()) {
            assertEquals(checkpoint, reader.index());
            reader.toEnd();
            writer.writeText("replacement");
            assertEquals("replacement", reader.readText());
            assertNull(reader.readText());
        }
    }

    @Test
    public void namedTailerWithNoRetainedSuccessorWaitsWithoutReplayingOrWarningUntilPublished() throws IOException {
        final File dir = getTmpDir();
        final SetTimeProvider clock = new SetTimeProvider(INITIAL_EPOCH_MS);
        final long checkpoint = RollCycles.FAST_DAILY.toIndex(1, 1);

        try (SingleChronicleQueue q = open(dir, clock, false, 1_000L);
             ExcerptAppender writer = q.createAppender()) {
            writer.writeText("0-a");
            writer.writeText("0-b");
            restoreCheckpoint(q, "delayed", checkpoint);
        }

        final int fromCycle = RollCycles.FAST_DAILY.toCycle(checkpoint);
        final int resumeCycle = fromCycle + 2;
        final long resumeIndex = RollCycles.FAST_DAILY.toIndex(resumeCycle, 0);
        final String expectedWarning = expectedGapWarning(
                fromCycle, checkpoint, resumeCycle, resumeIndex, "missing historical cycle");

        final Map<ExceptionKey, Integer> events = captureEvents(() -> {
            try (SingleChronicleQueue q = open(dir, clock, false, 1_000L);
                 ExcerptTailer named = q.createTailer("delayed")) {
                assertNull(named.readText());
                assertNull(named.readText());
                assertEquals(checkpoint, named.index());

                clock.advanceMillis(resumeCycle * DAY_MS);
                try (ExcerptAppender writer = q.createAppender()) {
                    writer.writeText("3-a");
                    assertEquals(resumeIndex, writer.lastIndexAppended());
                }

                assertEquals("3-a", named.readText());
                assertEquals(resumeIndex, named.lastReadIndex());
                assertNull(named.readText());
            }
        });
        assertSingleGapWarning(events, expectedWarning);
        final File[] rolls = dir.listFiles((parent, name) -> name.endsWith(SingleChronicleQueue.SUFFIX));
        assertNotNull(rolls);
        assertEquals("Only the original and successor rolls should exist", 2, rolls.length);
    }

    // A restored named position can precede delivery of its roll. Deleting the latest published roll
    // instead would invalidate the queue's write boundary before the tailer could open.
    private static void restoreCheckpoint(final SingleChronicleQueue queue, final String id, final long checkpoint) {
        try (LongValue position = queue.indexForId(id)) {
            position.setVolatileValue(checkpoint);
        }
    }

    @Test
    public void laterCycleDoesNotJustifySkippingPendingPublication() throws IOException {
        final File dir = getTmpDir();
        final SetTimeProvider clock = new SetTimeProvider(INITIAL_EPOCH_MS);
        final Path file;
        final long position;
        try (SingleChronicleQueue q = open(dir, clock, false, 2_000L);
             ExcerptAppender writer = q.createAppender()) {
            writer.writeText("first");
            writer.writeText("late");
            file = writer.currentFile().toPath();
            position = ((StoreAppender) writer).store.writePosition();
            clock.advanceMillis(DAY_MS);
            writer.writeText("next");
        }
        BackgroundResourceReleaser.releasePendingResources();
        final int ready = readIntAt(file, position);
        writeIntAt(file, position, ready | Wires.NOT_COMPLETE);
        try (SingleChronicleQueue q = open(dir, clock, false, 2_000L);
             ExcerptTailer reader = q.createTailer("late")) {
            assertEquals("first", reader.readText());
            final long checkpoint = reader.index();
            assertNull(reader.readText());
            assertEquals(checkpoint, reader.index());
            writeIntAt(file, position, ready);
            assertEquals("late", reader.readText());
            assertEquals("next", reader.readText());
            assertNull(reader.readText());
        }
    }

    private static SingleChronicleQueue open(final File dir,
                                             final SetTimeProvider clock,
                                             final boolean readOnly,
                                             final long timeoutMS) {
        return SingleChronicleQueueBuilder.binary(dir)
                .rollCycle(RollCycles.FAST_DAILY)
                .timeProvider(clock)
                .testBlockSize()
                .readOnly(readOnly)
                .timeoutMS(timeoutMS)
                .build();
    }

    private static String expectedGapWarning(final int fromCycle,
                                             final long skippedStart,
                                             final int resumeCycle,
                                             final long resumeIndex,
                                             final String reason) {
        return "Skipped historical gap index range [0x"
                + Long.toHexString(skippedStart) + ", 0x" + Long.toHexString(resumeIndex)
                + ") from cycle " + fromCycle + " to retained cycle " + resumeCycle
                + " (" + reason + ")";
    }

    private Map<ExceptionKey, Integer> captureEvents(final Runnable action) {
        final Map<ExceptionKey, Integer> events = Jvm.recordExceptions(false);
        try {
            action.run();
        } finally {
            recordExceptions();
        }
        return events;
    }

    private static int countGapWarnings(final Map<ExceptionKey, Integer> events) {
        int count = 0;
        for (Map.Entry<ExceptionKey, Integer> entry : events.entrySet()) {
            if (entry.getKey().level() == LogLevel.WARN
                    && entry.getKey().message() != null
                    && entry.getKey().message().contains("Skipped historical gap index range")) {
                count += entry.getValue();
            }
        }
        return count;
    }

    private static void assertSingleGapWarning(final Map<ExceptionKey, Integer> events, final String expectedWarning) {
        final List<String> matched = new ArrayList<>();
        int totalCount = 0;
        for (Map.Entry<ExceptionKey, Integer> entry : events.entrySet()) {
            if (entry.getKey().level() == LogLevel.WARN
                    && entry.getKey().message() != null
                    && entry.getKey().message().contains("Skipped historical gap index range")) {
                matched.add(entry.getKey().message() + " (x" + entry.getValue() + ")");
                totalCount += entry.getValue();
            }
        }
        assertEquals("Expected exactly one historical gap warning, saw: " + matched, 1, totalCount);
        assertEquals(1, matched.size());
        assertEquals(expectedWarning + " (x1)", matched.get(0));
    }

    private static int readIntAt(final Path file, final long offset) throws IOException {
        final byte[] buf = new byte[Integer.BYTES];
        try (RandomAccessFile raf = new RandomAccessFile(file.toFile(), "r")) {
            raf.seek(offset);
            raf.readFully(buf);
        }
        return ByteBuffer.wrap(buf).order(ByteOrder.nativeOrder()).getInt();
    }

    private static void writeIntAt(final Path file, final long offset, final int value) throws IOException {
        final byte[] buf = ByteBuffer.allocate(Integer.BYTES).order(ByteOrder.nativeOrder()).putInt(value).array();
        try (RandomAccessFile raf = new RandomAccessFile(file.toFile(), "rw")) {
            raf.seek(offset);
            raf.write(buf);
        }
    }
}
