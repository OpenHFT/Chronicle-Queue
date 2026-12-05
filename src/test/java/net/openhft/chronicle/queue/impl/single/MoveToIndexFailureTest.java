/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.core.OS;
import net.openhft.chronicle.core.time.SetTimeProvider;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.RollCycle;
import net.openhft.chronicle.queue.RollCycles;
import net.openhft.chronicle.queue.TailerDirection;
import net.openhft.chronicle.queue.TailerState;
import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static net.openhft.chronicle.core.io.Closeable.closeQuietly;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * What a tailer reads after {@link ExcerptTailer#moveToIndex(long)} returns false.
 * The default fixture has cycle A (a0, a1, a2), no cycle A+1, and cycle A+2 (b0, b1).
 */
public class MoveToIndexFailureTest extends QueueTestCommon {
    private static final RollCycle ROLL_CYCLE = RollCycles.FAST_DAILY;

    private final SetTimeProvider time = new SetTimeProvider("2026-11-01T12:00:00");
    private SingleChronicleQueue queue;
    private ExcerptAppender appender;
    private int cycleA;

    @Before
    public void createQueue() {
        queue = SingleChronicleQueueBuilder.binary(getTmpDir())
                .rollCycle(ROLL_CYCLE)
                .testBlockSize()
                .timeProvider(time)
                .build();
        appender = queue.createAppender();
        for (int i = 0; i < 3; i++)
            appender.writeText("a" + i);
        cycleA = ROLL_CYCLE.toCycle(appender.lastIndexAppended());
        time.advanceMillis(TimeUnit.DAYS.toMillis(2));
        for (int i = 0; i < 2; i++)
            appender.writeText("b" + i);
        assertEquals(cycleA + 2, ROLL_CYCLE.toCycle(appender.lastIndexAppended()));
    }

    @After
    public void closeQueue() {
        closeQuietly(appender, queue);
    }

    private long index(int cycle, long sequence) {
        return ROLL_CYCLE.toIndex(cycle, sequence);
    }

    @Test
    public void sequenceBeyondTheEndOfARolledCycleLeavesTheTailerWhereItWas() {
        for (long sequence : new long[]{4, 100, 1L << 20}) {
            try (ExcerptTailer tailer = queue.createTailer()) {
                assertEquals("a0", tailer.readText());
                assertFalse(tailer.moveToIndex(index(cycleA, sequence)));
                assertEquals("seq " + sequence, index(cycleA, 1), tailer.index());
                assertEquals("seq " + sequence, "a1", tailer.readText());
                assertEquals("a2", tailer.readText());
                assertEquals("b0", tailer.readText());
            }
        }
    }

    @Test
    public void failedShortMoveAheadInARolledCycleLeavesTheTailerWhereItWas() {
        // a target close ahead of the last successful move is found by a linear scan
        try (ExcerptTailer tailer = queue.createTailer()) {
            assertTrue(tailer.moveToIndex(index(cycleA, 0)));
            assertFalse(tailer.moveToIndex(index(cycleA, 5)));
            assertEquals(index(cycleA, 0), tailer.index());
            assertEquals("a0", tailer.readText());
            assertEquals("a1", tailer.readText());
        }
    }

    @Test
    public void failedShortMoveAheadInTheLastCycleWaitsLikeALongOne() {
        try (ExcerptTailer tailer = queue.createTailer()) {
            assertTrue(tailer.moveToIndex(index(cycleA + 2, 0)));
            assertFalse(tailer.moveToIndex(index(cycleA + 2, 4)));
            assertEquals(index(cycleA + 2, 4), tailer.index());
            assertNull(tailer.readText());
            for (int i = 2; i <= 4; i++)
                appender.writeText("b" + i);
            assertEquals("b4", tailer.readText());
            assertEquals(index(cycleA + 2, 5), tailer.index());
        }
    }

    @Test
    public void freshTailerStillReadsFromTheStartAfterAFailedMove() {
        try (ExcerptTailer tailer = queue.createTailer()) {
            assertFalse(tailer.moveToIndex(index(cycleA, 100)));
            assertEquals("a0", tailer.readText());
        }
    }

    @Test
    public void failedMoveDoesNotStopTheTailerReadingNewMessages() {
        try (ExcerptTailer tailer = queue.createTailer()) {
            tailer.toEnd();
            assertFalse(tailer.moveToIndex(index(cycleA, 100)));
            appender.writeText("b2");
            assertEquals("b2", tailer.readText());
        }
    }

    @Test
    public void uninitialisedTailerCreatedOnEmptyQueueRestoresCleanlyAndToStartWorks() {
        SetTimeProvider clock = new SetTimeProvider("2026-11-01T12:00:00");
        try (SingleChronicleQueue q = SingleChronicleQueueBuilder.binary(getTmpDir())
                .rollCycle(ROLL_CYCLE)
                .testBlockSize()
                .timeProvider(clock)
                .build();
             ExcerptTailer tailerForToStart = q.createTailer();
             ExcerptTailer tailerForRead = q.createTailer();
             ExcerptAppender app = q.createAppender()) {
            assertEquals(TailerState.UNINITIALISED, tailerForToStart.state());
            assertEquals(Integer.MIN_VALUE, tailerForToStart.cycle());
            assertEquals(TailerState.UNINITIALISED, tailerForRead.state());
            assertEquals(Integer.MIN_VALUE, tailerForRead.cycle());

            for (int i = 0; i < 3; i++)
                app.writeText("a" + i);
            int firstCycle = ROLL_CYCLE.toCycle(app.lastIndexAppended());
            clock.advanceMillis(TimeUnit.DAYS.toMillis(2));
            app.writeText("b0");

            assertFalse(tailerForToStart.moveToIndex(index(firstCycle, 100)));
            assertEquals(TailerState.UNINITIALISED, tailerForToStart.state());
            assertEquals(Integer.MIN_VALUE, tailerForToStart.cycle());
            assertEquals(0L, tailerForToStart.index());
            assertNull(((StoreTailer) tailerForToStart).wire());
            assertNull(((StoreTailer) tailerForToStart).wireForIndex());
            assertNull(tailerForToStart.currentFile());
            // toStart() must open firstCycle rather than skipping it because of stale this.cycle residue
            tailerForToStart.toStart();
            assertEquals("a0", tailerForToStart.readText());
            assertEquals("a1", tailerForToStart.readText());

            assertFalse(tailerForRead.moveToIndex(index(firstCycle, 100)));
            assertEquals(TailerState.UNINITIALISED, tailerForRead.state());
            assertEquals(Integer.MIN_VALUE, tailerForRead.cycle());
            assertEquals(0L, tailerForRead.index());
            assertNull(((StoreTailer) tailerForRead).wire());
            assertNull(((StoreTailer) tailerForRead).wireForIndex());
            assertEquals("a0", tailerForRead.readText());
        }
    }

    @Test
    public void newNamedTailerUninitialisedRestoresCleanlyAndPersistsZero() {
        try (ExcerptTailer named = queue.createTailer("fresh-named")) {
            assertEquals(TailerState.UNINITIALISED, named.state());
            assertEquals(Integer.MIN_VALUE, named.cycle());
            assertEquals(0L, named.index());

            assertFalse(named.moveToIndex(index(cycleA, 100)));
            assertEquals(TailerState.UNINITIALISED, named.state());
            assertEquals(Integer.MIN_VALUE, named.cycle());
            assertEquals(0L, named.index());
            assertNull(((StoreTailer) named).wire());
            assertNull(((StoreTailer) named).wireForIndex());
            assertNull(named.currentFile());
        }
        try (ExcerptTailer reopened = queue.createTailer("fresh-named")) {
            assertEquals(0L, reopened.index());
            assertEquals("a0", reopened.readText());
            assertEquals("a1", reopened.readText());
        }
    }

    @Test
    public void reopenedNamedTailerResumesAtItsNextRecordAfterFailedSeek() {
        try (ExcerptTailer initial = queue.createTailer("resume")) {
            assertEquals("a0", initial.readText());
        }
        try (ExcerptTailer resumed = queue.createTailer("resume")) {
            assertEquals(index(cycleA, 1), resumed.index());
            assertFalse(resumed.moveToIndex(index(cycleA, 100)));
            assertEquals(index(cycleA, 1), resumed.index());
            assertEquals("a1", resumed.readText());
        }
        try (ExcerptTailer reopened = queue.createTailer("resume")) {
            assertEquals(index(cycleA, 2), reopened.index());
            assertEquals("a2", reopened.readText());
            assertEquals("b0", reopened.readText());
        }
    }

    @Test
    public void backwardTailerRestoresPreviousRecordAndHandlesBeyondStart() {
        try (ExcerptTailer tailer = queue.createTailer().direction(TailerDirection.BACKWARD)) {
            assertTrue(tailer.moveToIndex(index(cycleA, 1)));
            assertFalse(tailer.moveToIndex(index(cycleA, 100)));
            assertEquals(index(cycleA, 1), tailer.index());
            assertEquals("a1", tailer.readText());
            assertEquals("a0", tailer.readText());
            assertNull(tailer.readText());
            assertEquals(TailerState.BEYOND_START_OF_CYCLE, tailer.state());

            long beyondStartIndex = tailer.index();
            int beyondStartCycle = tailer.cycle();
            assertFalse(tailer.moveToIndex(index(cycleA, 100)));
            assertEquals(TailerState.BEYOND_START_OF_CYCLE, tailer.state());
            assertEquals(beyondStartCycle, tailer.cycle());
            assertEquals(beyondStartIndex, tailer.index());
            assertNull(((StoreTailer) tailer).wire());
            assertNull(((StoreTailer) tailer).wireForIndex());
            assertNull(tailer.readText());
        }
    }

    @Test
    public void concurrentAppendAndRollBeforeLastCycleCheckFindsTargetInsteadOfRestoring() {
        SetTimeProvider clock = new SetTimeProvider("2026-11-01T12:00:00");
        SingleChronicleQueueBuilder builder = SingleChronicleQueueBuilder.binary(getTmpDir())
                .rollCycle(ROLL_CYCLE)
                .testBlockSize()
                .timeProvider(clock);
        builder.preBuild();
        AtomicBoolean armRollRace = new AtomicBoolean(false);
        AtomicReference<ExcerptAppender> appRef = new AtomicReference<>();
        try (SingleChronicleQueue q = new SingleChronicleQueue(builder) {
            @Override
            public int lastCycle() {
                if (armRollRace.compareAndSet(true, false)) {
                    ExcerptAppender app = appRef.get();
                    app.writeText("a2");
                    app.writeText("a3");
                    clock.advanceMillis(TimeUnit.DAYS.toMillis(1));
                    app.writeText("b0");
                }
                return super.lastCycle();
            }
        }; ExcerptAppender app = q.createAppender(); ExcerptTailer tailer = q.createTailer()) {
            appRef.set(app);
            app.writeText("a0");
            app.writeText("a1");
            int c0 = ROLL_CYCLE.toCycle(app.lastIndexAppended());
            assertTrue(tailer.moveToIndex(index(c0, 0)));

            armRollRace.set(true);
            assertTrue(tailer.moveToIndex(index(c0, 3)));
            assertEquals(index(c0, 3), tailer.index());
            assertEquals("a3", tailer.readText());
            assertEquals("b0", tailer.readText());
        }
    }

    @Test
    public void concurrentRollEndingJustBeforeTargetAdvancesToNextCycle() {
        SetTimeProvider clock = new SetTimeProvider("2026-11-01T12:00:00");
        SingleChronicleQueueBuilder builder = SingleChronicleQueueBuilder.binary(getTmpDir())
                .rollCycle(ROLL_CYCLE)
                .testBlockSize()
                .timeProvider(clock);
        builder.preBuild();
        AtomicBoolean armRollRace = new AtomicBoolean(false);
        AtomicReference<ExcerptAppender> appRef = new AtomicReference<>();
        try (SingleChronicleQueue q = new SingleChronicleQueue(builder) {
            @Override
            public int lastCycle() {
                if (armRollRace.compareAndSet(true, false)) {
                    ExcerptAppender app = appRef.get();
                    app.writeText("a2");
                    clock.advanceMillis(TimeUnit.DAYS.toMillis(1));
                    app.writeText("b0");
                }
                return super.lastCycle();
            }
        }; ExcerptAppender app = q.createAppender(); ExcerptTailer tailer = q.createTailer()) {
            appRef.set(app);
            app.writeText("a0");
            app.writeText("a1");
            int c0 = ROLL_CYCLE.toCycle(app.lastIndexAppended());
            assertTrue(tailer.moveToIndex(index(c0, 0)));

            // Sequence 3 becomes exactly one past the end of c0 once a2 is written and the queue rolls
            armRollRace.set(true);
            assertFalse(tailer.moveToIndex(index(c0, 3)));
            assertEquals(TailerState.END_OF_CYCLE, tailer.state());
            assertEquals("b0", tailer.readText());
        }
    }

    @Test
    public void restoreFailureWhenPreviousCycleFileIsRemovedLeavesCleanUninitialisedState() throws IOException {
        Assume.assumeFalse("Deleting a mapped queue file while open is not supported on Windows", OS.isWindows());
        SetTimeProvider clock = new SetTimeProvider("2026-11-01T12:00:00");
        try (SingleChronicleQueue q = SingleChronicleQueueBuilder.binary(getTmpDir())
                .rollCycle(ROLL_CYCLE)
                .testBlockSize()
                .timeProvider(clock)
                .build();
             ExcerptAppender app = q.createAppender();
             ExcerptTailer tailer = q.createTailer()) {
            app.writeText("a0");
            app.writeText("a1");
            int cA = ROLL_CYCLE.toCycle(app.lastIndexAppended());

            clock.advanceMillis(TimeUnit.DAYS.toMillis(1));
            app.writeText("b0");
            app.writeText("b1");
            int cB = ROLL_CYCLE.toCycle(app.lastIndexAppended());

            clock.advanceMillis(TimeUnit.DAYS.toMillis(1));
            app.writeText("c0");

            assertEquals("a0", tailer.readText());
            long indexBefore = tailer.index();
            assertEquals(index(cA, 1), indexBefore);
            File cycleAFile = tailer.currentFile();
            assertTrue(cycleAFile != null && cycleAFile.exists());

            // Simulate retention removing cycle A before the failed seek releases it and tries to restore
            Files.delete(cycleAFile.toPath());
            q.refreshDirectoryListing();

            assertFalse(tailer.moveToIndex(index(cB, 100)));

            assertEquals(TailerState.UNINITIALISED, tailer.state());
            assertEquals(Integer.MIN_VALUE, tailer.cycle());
            assertEquals(indexBefore, tailer.index());
            assertNull(((StoreTailer) tailer).wire());
            assertNull(((StoreTailer) tailer).wireForIndex());
            assertNull(tailer.currentFile());
            // The tailer recovers cleanly to the earliest surviving cycle on the next read
            assertEquals("b0", tailer.readText());
        }
    }

    @Test
    public void indexAfterTheLastIsWaitedFor() {
        // unchanged pin: a tailer moved to the next index to be written reads it once it is written
        try (ExcerptTailer tailer = queue.createTailer()) {
            assertFalse(tailer.moveToIndex(index(cycleA + 2, 2)));
            assertNull(tailer.readText());
            appender.writeText("b2");
            assertEquals("b2", tailer.readText());
        }
    }

    @Test
    public void indexAheadInTheLastCycleIsWaitedFor() {
        // unchanged pin: the last cycle can still grow, so the tailer waits for that index
        try (ExcerptTailer tailer = queue.createTailer()) {
            assertFalse(tailer.moveToIndex(index(cycleA + 2, 4)));
            assertNull(tailer.readText());
            for (int i = 2; i <= 4; i++)
                appender.writeText("b" + i);
            assertEquals("b4", tailer.readText());
        }
    }

    @Test
    public void onePastTheEndOfARolledCycleMovesToTheNextCycle() {
        // unchanged pin: the next readable index after the end of a rolled cycle is the start of the next cycle
        try (ExcerptTailer tailer = queue.createTailer()) {
            assertFalse(tailer.moveToIndex(index(cycleA, 3)));
            assertEquals("b0", tailer.readText());
        }
    }

    @Test
    public void missingCycleLeavesTheTailerWhereItWas() {
        // unchanged pin
        try (ExcerptTailer tailer = queue.createTailer()) {
            assertEquals("a0", tailer.readText());
            assertFalse(tailer.moveToIndex(index(cycleA + 1, 0)));
            assertEquals("a1", tailer.readText());
        }
    }
}
