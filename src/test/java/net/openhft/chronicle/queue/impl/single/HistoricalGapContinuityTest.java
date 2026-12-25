/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.core.OS;
import net.openhft.chronicle.core.io.BackgroundResourceReleaser;
import net.openhft.chronicle.core.time.SetTimeProvider;
import net.openhft.chronicle.core.values.LongValue;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.RollCycles;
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
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class HistoricalGapContinuityTest extends QueueTestCommon {

    private static final long DAY_MS = RollCycles.FAST_DAILY.lengthInMillis();
    private static final long INITIAL_EPOCH_MS = 18_000L * DAY_MS;

    @Test
    public void explicitToEndOnEmptyQueueCancelsMissingCheckpoint() {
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
    public void namedTailerCrossesDeletedInteriorHistoricalRollWithSingleWarning() throws IOException {
        final ThreeRollFixture fixture = createThreeRollFixture(true);
        Files.delete(fixture.rolls[1]);

        final int fromCycle = RollCycles.FAST_DAILY.toCycle(fixture.checkpoint);
        final int resumeCycle = RollCycles.FAST_DAILY.toCycle(fixture.cycle2FirstIndex);
        expectException(expectedGapWarning(
                fromCycle, fixture.checkpoint, resumeCycle, fixture.cycle2FirstIndex, "missing historical cycle"));

        try (SingleChronicleQueue q = open(fixture.dir, fixture.clock, false, 2_000L);
             ExcerptTailer tailer = q.createTailer("billing")) {
            assertEquals("2-a", tailer.readText());
            assertEquals(fixture.cycle2FirstIndex, tailer.lastReadIndex());
        }
        try (SingleChronicleQueue q = open(fixture.dir, fixture.clock, false, 2_000L);
             ExcerptTailer tailer = q.createTailer("billing")) {
            assertEquals("2-b", tailer.readText());
            assertNull(tailer.readText());
        }
        assertEquals(1, countRecordedWarnings("Skipped historical gap index range"));
        assertTrue("deleted roll must stay deleted", Files.notExists(fixture.rolls[1]));
    }

    @Test
    public void namedTailerDoesNotSkipUnreadableHistoricalRollOrAdvanceCheckpoint() throws IOException {
        Assume.assumeFalse(OS.isWindows());
        final ThreeRollFixture fixture = createThreeRollFixture(true);
        final Set<PosixFilePermission> originalPerms = Files.getPosixFilePermissions(fixture.rolls[1]);
        final int checkpointCycle = RollCycles.FAST_DAILY.toCycle(fixture.checkpoint);
        try {
            Files.setPosixFilePermissions(fixture.rolls[1], PosixFilePermissions.fromString("---------"));
            Assume.assumeFalse("Skipping permission-denied test when chmod 000 remains readable (e.g. root)",
                    Files.isReadable(fixture.rolls[1]));
            assertFalse(Files.isReadable(fixture.rolls[1]));

            try (SingleChronicleQueue q = open(fixture.dir, fixture.clock, false, 2_000L)) {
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
                        fixture.checkpoint, persistedCheckpoint);
                assertEquals("Persisted checkpoint cycle must remain in roll 1",
                        checkpointCycle, RollCycles.FAST_DAILY.toCycle(persistedCheckpoint));
            }
            BackgroundResourceReleaser.releasePendingResources();
        } finally {
            Files.setPosixFilePermissions(fixture.rolls[1], originalPerms);
        }

        try (SingleChronicleQueue q = open(fixture.dir, fixture.clock, false, 2_000L);
             ExcerptTailer tailer = q.createTailer("billing")) {
            assertEquals("1-b", tailer.readText());
            assertEquals("2-a", tailer.readText());
            assertEquals("2-b", tailer.readText());
            assertNull(tailer.readText());
        }
    }

    @Test
    public void readOnlyTailerDoesNotSkipUnreadableHistoricalRoll() throws IOException {
        Assume.assumeFalse(OS.isWindows());
        final ThreeRollFixture fixture = createThreeRollFixture(false);
        final Set<PosixFilePermission> originalPerms = Files.getPosixFilePermissions(fixture.rolls[1]);
        try {
            Files.setPosixFilePermissions(fixture.rolls[1], PosixFilePermissions.fromString("---------"));
            Assume.assumeFalse("Skipping permission-denied test when chmod 000 remains readable (e.g. root)",
                    Files.isReadable(fixture.rolls[1]));

            try (SingleChronicleQueue q = open(fixture.dir, fixture.clock, true, 2_000L);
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
            BackgroundResourceReleaser.releasePendingResources();
        } finally {
            Files.setPosixFilePermissions(fixture.rolls[1], originalPerms);
        }

        try (SingleChronicleQueue q = open(fixture.dir, fixture.clock, true, 2_000L);
             ExcerptTailer tailer = q.createTailer()) {
            assertEquals("0-a", tailer.readText());
            assertEquals("0-b", tailer.readText());
            assertEquals("1-a", tailer.readText());
            assertEquals("1-b", tailer.readText());
            assertEquals("2-a", tailer.readText());
            assertEquals("2-b", tailer.readText());
            assertNull(tailer.readText());
        }
    }

    @Test
    public void namedTailerWithNoRetainedSuccessorWaitsWithoutReplayingOrWarningUntilPublished() {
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
        expectException(expectedGapWarning(
                fromCycle, checkpoint, resumeCycle, resumeIndex, "missing historical cycle"));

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
        assertEquals(1, countRecordedWarnings("Skipped historical gap index range"));
        final File[] rolls = dir.listFiles((parent, name) -> name.endsWith(SingleChronicleQueue.SUFFIX));
        assertNotNull(rolls);
        assertEquals("Only the original and successor rolls should exist", 2, rolls.length);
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

    private ThreeRollFixture createThreeRollFixture(final boolean createBillingCheckpoint) {
        final File dir = getTmpDir();
        final SetTimeProvider clock = new SetTimeProvider(INITIAL_EPOCH_MS);
        final Path[] rolls = new Path[3];
        long checkpoint = 0L;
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
            if (createBillingCheckpoint) {
                try (ExcerptTailer tailer = q.createTailer("billing")) {
                    assertEquals("0-a", tailer.readText());
                    assertEquals("0-b", tailer.readText());
                    assertEquals("1-a", tailer.readText());
                    checkpoint = tailer.index();
                }
            }
        }
        BackgroundResourceReleaser.releasePendingResources();
        return new ThreeRollFixture(dir, clock, rolls, checkpoint, cycle2FirstIndex);
    }

    private static final class ThreeRollFixture {
        final File dir;
        final SetTimeProvider clock;
        final Path[] rolls;
        final long checkpoint;
        final long cycle2FirstIndex;

        ThreeRollFixture(File dir, SetTimeProvider clock, Path[] rolls, long checkpoint, long cycle2FirstIndex) {
            this.dir = dir;
            this.clock = clock;
            this.rolls = rolls;
            this.checkpoint = checkpoint;
            this.cycle2FirstIndex = cycle2FirstIndex;
        }
    }

    // A restored named position can precede delivery of its roll. Deleting the latest published roll
    // instead would invalidate the queue's write boundary before the tailer could open.
    private static void restoreCheckpoint(final SingleChronicleQueue queue, final String id, final long checkpoint) {
        try (LongValue position = queue.indexForId(id)) {
            position.setVolatileValue(checkpoint);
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
