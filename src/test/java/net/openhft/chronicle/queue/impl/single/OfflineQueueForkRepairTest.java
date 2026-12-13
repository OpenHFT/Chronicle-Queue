/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.bytes.Bytes;
import net.openhft.chronicle.core.io.BackgroundResourceReleaser;
import net.openhft.chronicle.core.time.SetTimeProvider;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.RollCycles;
import net.openhft.chronicle.wire.DocumentContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

/**
 * QUEUE-205 Part 2: lock-held, crash-restartable offline cross-roll fork repair.
 */
class OfflineQueueForkRepairTest {

    private static final long DAY_MS = TimeUnit.DAYS.toMillis(1);
    private static final long START_MS = 1_700_000_000_000L - (1_700_000_000_000L % DAY_MS) + 1000;

    @TempDir
    Path tmp;

    @AfterEach
    void releaseMappingsBeforeTemporaryDirectoryCleanup() {
        // JUnit deletes @TempDir after this callback; closed queues can still have deferred unmaps.
        BackgroundResourceReleaser.releasePendingResources();
    }

    private static SingleChronicleQueue open(File dir, SetTimeProvider time) {
        return SingleChronicleQueueBuilder.binary(dir).rollCycle(RollCycles.FAST_DAILY).timeProvider(time).build();
    }

    private static Bytes<byte[]> bytes(String s) {
        return Bytes.wrapForRead(s.getBytes(StandardCharsets.ISO_8859_1));
    }

    private static List<String> readAll(File dir, SetTimeProvider time, List<Long> indices) {
        final List<String> out = new ArrayList<>();
        try (SingleChronicleQueue q = open(dir, time); ExcerptTailer t = q.createTailer()) {
            for (; ; ) {
                try (DocumentContext dc = t.readingDocument()) {
                    if (!dc.isPresent())
                        break;
                    if (indices != null)
                        indices.add(dc.index());
                    out.add(dc.wire().bytes().toString());
                }
            }
        }
        return out;
    }

    /**
     * Host A writes 0..2 in cycle C and two un-replicated records in C+1 (forced roll); the certified prefix is
     * [C:0 .. C:1]. After repair A has exactly that prefix, C+1 is quarantined, metadata bounds point at C and the
     * fork cycle is open, so the new primary's C:2 can be applied strictly.
     */
    private File buildForkedHostA(String name, SetTimeProvider time) {
        final File dir = tmp.resolve(name).toFile();
        try (SingleChronicleQueue q = open(dir, time); ExcerptAppender app = q.createAppender()) {
            app.writeBytes(bytes("common-0"));
            app.writeBytes(bytes("common-1"));
            app.writeBytes(bytes("A-only-2"));
            time.advanceMillis(DAY_MS); // forced cross-roll C -> C+1
            app.writeBytes(bytes("A-only-C1-0"));
            app.writeBytes(bytes("A-only-C1-1"));
            q.tableStorePut("chronicle.lastIndexReplicated", q.lastIndex());
            q.tableStorePut("chronicle.lastAcknowledgedIndexReplicated", q.lastIndex());
            q.tableStorePut("index.fixReader", q.lastIndex() + 1);
            q.tableStorePut("chronicle.replicationDivergentHaltIndex", q.lastIndex());
        }
        return dir;
    }

    @Test
    void crossRollForkRepairQuarantinesHigherCycleRebuildsForkCycleAndReopensCleanly() {
        final SetTimeProvider time = new SetTimeProvider(START_MS);
        final File dir = buildForkedHostA("hostA", time);
        final int cycleC = RollCycles.FAST_DAILY.toCycle(readIndices(dir, time).get(0));
        final long forkIndex = RollCycles.FAST_DAILY.toIndex(cycleC, 1);

        final OfflineQueueForkRepairer.RepairResult result = OfflineQueueForkRepairer.forQueue(dir)
                .inclusiveForkIndex(forkIndex)
                .termEpoch(2)
                .clearKeys("chronicle.replicationDivergentHaltIndex")
                .repair();

        assertEquals(cycleC, result.forkCycle());
        assertEquals(1, result.quarantinedFiles().size());
        assertTrue(result.quarantinedFiles().get(0).isFile());
        assertTrue(result.preRepairForkCycleFile().isFile());
        assertEquals(2, result.retainedRecordsInForkCycle());
        assertFalse(OfflineQueueForkRepairer.hasPendingRepair(dir));
        assertEquals(1, cqFiles(dir).length, "only the fork cycle remains in the active directory");

        // Reopen writable: no "Highest/current roll disappeared" failure, bounds and cursors rewound.
        try (SingleChronicleQueue q = open(dir, time)) {
            assertEquals(cycleC, q.lastCycle());
            assertEquals(cycleC, q.firstCycle());
            assertEquals(forkIndex, q.lastIndex());
            assertEquals(forkIndex, q.lastIndexReplicated());
            assertEquals(forkIndex, q.lastAcknowledgedIndexReplicated());
            assertEquals(forkIndex + 1, q.tableStoreGet("index.fixReader"));
            assertEquals(-1, q.tableStoreGet("chronicle.replicationDivergentHaltIndex"));
            // The new primary (promoted in cycle C) continues at C:2: the rebuilt fork cycle is open, not sealed.
            try (ExcerptAppender app = q.createAppender()) {
                ((InternalAppender) app).writeBytesStrict(forkIndex + 1, bytes("B-primary-2"));
                ((InternalAppender) app).writeBytesStrict(forkIndex + 1, bytes("B-primary-2"));
                assertThrows(DivergentQueueIndexException.class,
                        () -> ((InternalAppender) app).writeBytesStrict(forkIndex, bytes("A-only-2")));
            }
        }
        assertEquals(java.util.Arrays.asList("common-0", "common-1", "B-primary-2"), readAll(dir, time, null));
    }

    @ParameterizedTest
    @EnumSource(value = OfflineQueueForkRepairer.Phase.class, names = {"INTENT_RECORDED", "CYCLES_QUARANTINED",
            "LISTING_BOUNDS_REWRITTEN", "FORK_CYCLE_STAGED", "FORK_CYCLE_SWAPPED", "TABLE_KEYS_REWOUND"})
    void repairResumesAfterCrashAtEveryDestructiveStep(OfflineQueueForkRepairer.Phase crashPhase) {
        final SetTimeProvider time = new SetTimeProvider(START_MS);
        final File dir = buildForkedHostA("crash-" + crashPhase, time);
        final int cycleC = RollCycles.FAST_DAILY.toCycle(readIndices(dir, time).get(0));
        final long forkIndex = RollCycles.FAST_DAILY.toIndex(cycleC, 1);

        final OfflineQueueForkRepairer.SimulatedCrashException crash = assertThrows(
                OfflineQueueForkRepairer.SimulatedCrashException.class,
                () -> OfflineQueueForkRepairer.forQueue(dir).inclusiveForkIndex(forkIndex).termEpoch(3)
                        .crashAfter(crashPhase).repair());
        assertEquals(crashPhase, crash.phase());
        assertTrue(OfflineQueueForkRepairer.hasPendingRepair(dir));

        final OfflineQueueForkRepairer.RepairResult result = OfflineQueueForkRepairer.resumePending(dir);
        assertTrue(result.resumed());
        assertFalse(OfflineQueueForkRepairer.hasPendingRepair(dir));
        final List<Long> indices = new ArrayList<>();
        assertEquals(java.util.Arrays.asList("common-0", "common-1"), readAll(dir, time, indices));
        assertEquals(forkIndex, (long) indices.get(indices.size() - 1));
        try (SingleChronicleQueue q = open(dir, time); ExcerptAppender app = q.createAppender()) {
            assertEquals(cycleC, q.lastCycle());
            assertEquals(forkIndex, q.lastIndexReplicated());
            ((InternalAppender) app).writeBytesStrict(forkIndex + 1, bytes("B-primary-2"));
        }
    }

    @Test
    void forkBeforeFirstRecordQuarantinesEveryCycle() {
        final SetTimeProvider time = new SetTimeProvider(START_MS);
        final File dir = buildForkedHostA("no-common", time);
        final int cycleC = RollCycles.FAST_DAILY.toCycle(readIndices(dir, time).get(0));
        final OfflineQueueForkRepairer.RepairResult result = OfflineQueueForkRepairer.forQueue(dir)
                .inclusiveForkIndex(-1).termEpoch(4).repair();
        assertEquals(DirectoryListing.UNSET_CYCLE, result.forkCycle());
        assertEquals(2, result.quarantinedFiles().size());
        assertEquals(0, cqFiles(dir).length);
        try (SingleChronicleQueue q = open(dir, time); ExcerptAppender app = q.createAppender()) {
            assertEquals(-1, q.lastIndexReplicated());
            assertEquals(0, q.tableStoreGet("index.fixReader"));
            ((InternalAppender) app).writeBytesStrict(RollCycles.FAST_DAILY.toIndex(cycleC, 0), bytes("B-0"));
        }
        assertEquals(java.util.Collections.singletonList("B-0"), readAll(dir, time, null));
    }

    @Test
    void repairRefusesUncommittedForkIndex() {
        final SetTimeProvider time = new SetTimeProvider(START_MS);
        final File dir = buildForkedHostA("bad-fork", time);
        final int cycleC = RollCycles.FAST_DAILY.toCycle(readIndices(dir, time).get(0));
        assertThrows(IllegalStateException.class, () -> OfflineQueueForkRepairer.forQueue(dir)
                .inclusiveForkIndex(RollCycles.FAST_DAILY.toIndex(cycleC, 9)).termEpoch(5).repair());
        assertFalse(OfflineQueueForkRepairer.hasPendingRepair(dir), "no intent is recorded when planning fails");
        assertEquals(2, cqFiles(dir).length);
    }

    private static List<Long> readIndices(File dir, SetTimeProvider time) {
        final List<Long> indices = new ArrayList<>();
        readAll(dir, time, indices);
        return indices;
    }

    private static File[] cqFiles(File dir) {
        try (Stream<Path> s = Files.list(dir.toPath())) {
            return s.filter(p -> p.toString().endsWith(SingleChronicleQueue.SUFFIX)).map(Path::toFile).toArray(File[]::new);
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    @Test
    void repeatedRepairUnderDefaultTermZeroAvoidsQuarantineCollisions() {
        final SetTimeProvider time = new SetTimeProvider(START_MS);
        final File dir = buildForkedHostA("repeat-term0", time);
        final int cycleC = RollCycles.FAST_DAILY.toCycle(readIndices(dir, time).get(0));
        final long forkIndex1 = RollCycles.FAST_DAILY.toIndex(cycleC, 1);
        final OfflineQueueForkRepairer.RepairResult first = OfflineQueueForkRepairer.forQueue(dir)
                .inclusiveForkIndex(forkIndex1).repair();
        assertTrue(first.preRepairForkCycleFile().isFile());

        final long forkIndex0 = RollCycles.FAST_DAILY.toIndex(cycleC, 0);
        final OfflineQueueForkRepairer.RepairResult second = OfflineQueueForkRepairer.forQueue(dir)
                .inclusiveForkIndex(forkIndex0).repair();
        assertTrue(second.preRepairForkCycleFile().isFile());
        assertNotEquals(first.preRepairForkCycleFile(), second.preRepairForkCycleFile());
        assertEquals(java.util.Collections.singletonList("common-0"), readAll(dir, time, null));
    }

    @Test
    void pendingIntentBlocksNormalQueueOpenAndResumesOnRelocatedDirectory() throws Exception {
        final SetTimeProvider time = new SetTimeProvider(START_MS);
        final File dir = buildForkedHostA("relocate-orig", time);
        final int cycleC = RollCycles.FAST_DAILY.toCycle(readIndices(dir, time).get(0));
        final long forkIndex = RollCycles.FAST_DAILY.toIndex(cycleC, 1);

        assertThrows(OfflineQueueForkRepairer.SimulatedCrashException.class,
                () -> OfflineQueueForkRepairer.forQueue(dir).inclusiveForkIndex(forkIndex).termEpoch(7)
                        .crashAfter(OfflineQueueForkRepairer.Phase.LISTING_BOUNDS_REWRITTEN).repair());
        assertTrue(OfflineQueueForkRepairer.hasPendingRepair(dir));
        assertThrows(IllegalStateException.class, () -> open(dir, time));

        final File relocated = tmp.resolve("relocate-moved").toFile();
        Files.move(dir.toPath(), relocated.toPath());
        final OfflineQueueForkRepairer.RepairResult result = OfflineQueueForkRepairer.resumePending(relocated);
        assertTrue(result.resumed());
        assertEquals(relocated.getAbsoluteFile(), result.queueDir());
        assertEquals(java.util.Arrays.asList("common-0", "common-1"), readAll(relocated, time, null));
    }
}
