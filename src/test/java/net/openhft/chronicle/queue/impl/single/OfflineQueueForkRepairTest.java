/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.bytes.Bytes;
import net.openhft.chronicle.core.Jvm;
import net.openhft.chronicle.core.OS;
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
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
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
    void releaseQueueMappings() {
        // JUnit deletes the temporary directory immediately after this callback.
        BackgroundResourceReleaser.releasePendingResources();
    }

    private static void awaitRepairLockRelease(File dir) throws IOException {
        Path lockFile = dir.toPath().resolve("fork-repair.lock");
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        try (FileChannel channel = FileChannel.open(lockFile, StandardOpenOption.WRITE)) {
            do {
                try (FileLock lock = channel.tryLock()) {
                    if (lock != null)
                        return;
                }
                Jvm.pause(10);
            } while (System.nanoTime() < deadline);
        }
        fail("Terminated child still holds " + lockFile);
    }

    private static SingleChronicleQueue open(File dir, SetTimeProvider time) {
        return SingleChronicleQueueBuilder.binary(dir).rollCycle(RollCycles.FAST_DAILY).testBlockSize().timeProvider(time).build();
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
            "LISTING_BOUNDS_REWRITTEN", "FORK_CYCLE_STAGED", "FORK_CYCLE_SWAPPED", "PREFIX_CERTIFIED", "TABLE_KEYS_REWOUND"})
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

    private static void moveOfflineDirectory(Path source, Path target) throws IOException {
        BackgroundResourceReleaser.releasePendingResources();
        // Windows can still be closing a mapped file when the directory move starts.
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        for (;;) {
            try {
                Files.move(source, target);
                return;
            } catch (AccessDeniedException denied) {
                if (!OS.isWindows() || System.nanoTime() >= deadline)
                    throw denied;
                Jvm.pause(10);
            }
        }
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
        moveOfflineDirectory(dir.toPath(), relocated.toPath());
        final OfflineQueueForkRepairer.RepairResult result = OfflineQueueForkRepairer.resumePending(relocated);
        assertTrue(result.resumed());
        assertEquals(relocated.getAbsoluteFile(), result.queueDir());
        assertEquals(java.util.Arrays.asList("common-0", "common-1"), readAll(relocated, time, null));
    }

    @Test
    void haltAndIntentRemainDurableAfterSwapBeforePrefixCertificationAndImmutableRequestRejectsTampering() {
        final String haltKey = "chronicle.replicationDivergentHaltIndex";
        final SetTimeProvider time = new SetTimeProvider(START_MS);
        final File dir = buildForkedHostA("immutable-cert", time);
        final int cycleC = RollCycles.FAST_DAILY.toCycle(readIndices(dir, time).get(0));
        final long forkIndex = RollCycles.FAST_DAILY.toIndex(cycleC, 1);
        final long certifiedDigest;
        final long expectedHaltIndex;
        try (SingleChronicleQueue q = open(dir, time)) {
            expectedHaltIndex = q.tableStoreGet(haltKey);
            assertTrue(expectedHaltIndex > forkIndex);
            certifiedDigest = OfflineQueueForkRepairer.cumulativePrefixHash64(q, forkIndex);
        }

        // 1. Live appendLock holder refuses repair with zero writes and no quarantine directory created.
        try (SingleChronicleQueue live = open(dir, time)) {
            live.appendLock().lock();
            try {
                assertThrows(IllegalStateException.class, () -> OfflineQueueForkRepairer.forQueue(dir)
                        .inclusiveForkIndex(forkIndex).termEpoch(9)
                        .expectedPrefixDigest(certifiedDigest).clearKeys(haltKey).repair());
            } finally {
                live.appendLock().unlock();
            }
        }
        assertFalse(OfflineQueueForkRepairer.hasPendingRepair(dir));
        assertFalse(OfflineQueueForkRepairer.quarantineDir(dir, 9).exists());

        // 2. Wrong pre-intent certificate makes zero writes and creates no quarantine directory.
        assertThrows(OfflineQueueForkRepairer.PrefixMismatchException.class, () -> OfflineQueueForkRepairer.forQueue(dir)
                .inclusiveForkIndex(forkIndex).termEpoch(9)
                .expectedPrefixDigest(certifiedDigest ^ 0x55AA55AA55AA55AAL).clearKeys(haltKey).repair());
        assertFalse(OfflineQueueForkRepairer.hasPendingRepair(dir));
        assertFalse(OfflineQueueForkRepairer.quarantineDir(dir, 9).exists());

        // 3. Crash right after FORK_CYCLE_SWAPPED (before PREFIX_CERTIFIED and TABLE_KEYS_REWOUND):
        //    both fork-repair.intent AND the durable halt marker must still be intact.
        final OfflineQueueForkRepairer.SimulatedCrashException crash = assertThrows(
                OfflineQueueForkRepairer.SimulatedCrashException.class,
                () -> OfflineQueueForkRepairer.forQueue(dir)
                        .inclusiveForkIndex(forkIndex).termEpoch(9)
                        .expectedPrefixDigest(certifiedDigest).clearKeys(haltKey)
                        .crashAfter(OfflineQueueForkRepairer.Phase.FORK_CYCLE_SWAPPED).repair());
        assertEquals(OfflineQueueForkRepairer.Phase.FORK_CYCLE_SWAPPED, crash.phase());
        assertTrue(OfflineQueueForkRepairer.hasPendingRepair(dir));
        final File quarantine = OfflineQueueForkRepairer.quarantineDir(dir, 9);
        final List<String> quarantineSnapshot = java.util.Arrays.asList(Objects.requireNonNull(quarantine.list()));

        // Normal open is blocked while intent is pending.
        assertThrows(IllegalStateException.class, () -> open(dir, time));

        // Stale term, missing proof, changed clear+index keys together, and wrong certificate are all rejected without mutation.
        assertThrows(IllegalStateException.class, () -> OfflineQueueForkRepairer.forQueue(dir)
                .inclusiveForkIndex(forkIndex).termEpoch(8)
                .expectedPrefixDigest(certifiedDigest).clearKeys(haltKey).repair());
        assertThrows(IllegalStateException.class, () -> OfflineQueueForkRepairer.forQueue(dir)
                .inclusiveForkIndex(forkIndex).termEpoch(9)
                .clearKeys(haltKey).repair());
        assertThrows(IllegalStateException.class, () -> OfflineQueueForkRepairer.forQueue(dir)
                .inclusiveForkIndex(forkIndex).termEpoch(9)
                .expectedPrefixDigest(certifiedDigest)
                .clearKeys(haltKey, "extra.clear").rewindIndexKeys("extra.index").repair());
        assertThrows(OfflineQueueForkRepairer.PrefixMismatchException.class, () -> OfflineQueueForkRepairer.forQueue(dir)
                .inclusiveForkIndex(forkIndex).termEpoch(9)
                .expectedPrefixDigest(certifiedDigest ^ 0xCAFEBABEDEADBEEFL).clearKeys(haltKey).repair());

        assertTrue(OfflineQueueForkRepairer.hasPendingRepair(dir));
        assertEquals(quarantineSnapshot, java.util.Arrays.asList(Objects.requireNonNull(quarantine.list())));

        // Verify durable halt key in metadata.cq4t was NOT cleared before certification succeeded!
        final SingleChronicleQueueBuilder metaBuilder = SingleChronicleQueueBuilder.binary(dir);
        metaBuilder.initializeMetadata();
        try (net.openhft.chronicle.queue.impl.TableStore<SCQMeta> meta = metaBuilder.metaStore();
             net.openhft.chronicle.core.values.LongValue haltVal = meta.doWithExclusiveLock(ts -> ts.acquireValueFor(haltKey))) {
            assertEquals(expectedHaltIndex, haltVal.getVolatileValue());
        }
        net.openhft.chronicle.core.io.BackgroundResourceReleaser.releasePendingResources();

        // 4. Valid resume completes certification, clears halt key, and valid retry twice retains exact one prefix.
        final OfflineQueueForkRepairer.RepairResult resumed = OfflineQueueForkRepairer.forQueue(dir)
                .inclusiveForkIndex(forkIndex).termEpoch(9)
                .expectedPrefixDigest(certifiedDigest).clearKeys(haltKey).repair();
        assertTrue(resumed.resumed());
        assertFalse(OfflineQueueForkRepairer.hasPendingRepair(dir));
        try (SingleChronicleQueue q = open(dir, time)) {
            assertEquals(-1L, q.tableStoreGet(haltKey));
        }
        final OfflineQueueForkRepairer.RepairResult retry = OfflineQueueForkRepairer.forQueue(dir)
                .inclusiveForkIndex(forkIndex).termEpoch(9)
                .expectedPrefixDigest(certifiedDigest).clearKeys(haltKey).repair();
        assertFalse(retry.resumed());
        assertEquals(java.util.Arrays.asList("common-0", "common-1"), readAll(dir, time, null));
    }

    @Test
    void ambiguousCommaKeysRoundTripLosslesslyAcrossBothBuilderAndGenericResume() throws Exception {
        for (boolean genericResume : new boolean[]{false, true}) {
            final SetTimeProvider time = new SetTimeProvider(START_MS);
            final File dir = buildForkedHostA("comma-keys-" + genericResume, time);
            final int cycleC = RollCycles.FAST_DAILY.toCycle(readIndices(dir, time).get(0));
            final long forkIndex = RollCycles.FAST_DAILY.toIndex(cycleC, 1);
            final long keepDesk = forkIndex + 111L;
            final long keepOrders = forkIndex + 222L;
            final long clearCombined = forkIndex + 333L;
            final long keepIdx = forkIndex + 444L;
            final long keepAlpha = forkIndex + 555L;
            final long rewindCombined = forkIndex + 666L;

            try (SingleChronicleQueue q = open(dir, time)) {
                q.tableStorePut("desk", keepDesk);
                q.tableStorePut("orders", keepOrders);
                q.tableStorePut("desk,orders", clearCombined);
                q.tableStorePut("idx", keepIdx);
                q.tableStorePut("alpha", keepAlpha);
                q.tableStorePut("idx,alpha", rewindCombined);
            }

            assertThrows(OfflineQueueForkRepairer.SimulatedCrashException.class,
                    () -> OfflineQueueForkRepairer.forQueue(dir)
                            .inclusiveForkIndex(forkIndex)
                            .termEpoch(11)
                            .clearKeys("desk,orders")
                            .rewindIndexKeys("idx,alpha")
                            .crashAfter(OfflineQueueForkRepairer.Phase.FORK_CYCLE_SWAPPED)
                            .repair());

            final OfflineQueueForkRepairer.RepairResult res = genericResume
                    ? OfflineQueueForkRepairer.resumePending(dir)
                    : OfflineQueueForkRepairer.forQueue(dir)
                            .inclusiveForkIndex(forkIndex)
                            .termEpoch(11)
                            .clearKeys("desk,orders")
                            .rewindIndexKeys("idx,alpha")
                            .repair();
            assertTrue(res.resumed());
            try (SingleChronicleQueue q = open(dir, time)) {
                assertEquals(-1L, q.tableStoreGet("desk,orders"), "Combined comma clear key must be cleared");
                assertEquals(keepDesk, q.tableStoreGet("desk"), "Unrelated 'desk' key must remain untouched");
                assertEquals(keepOrders, q.tableStoreGet("orders"), "Unrelated 'orders' key must remain untouched");
                assertEquals(forkIndex, q.tableStoreGet("idx,alpha"), "Combined comma index key must rewind to forkIndex");
                assertEquals(keepIdx, q.tableStoreGet("idx"), "Unrelated 'idx' key must remain untouched");
                assertEquals(keepAlpha, q.tableStoreGet("alpha"), "Unrelated 'alpha' key must remain untouched");
            }
        }
    }

    @Test
    void corruptedOrLegacyIntentRefusesCertificateDowngradeAndAbsentMetadataRefusesWithoutLockSkip() throws Exception {
        final String haltKey = "chronicle.replicationDivergentHaltIndex";
        final SetTimeProvider time = new SetTimeProvider(START_MS);
        final File dir = buildForkedHostA("downgrade-guard", time);
        final int cycleC = RollCycles.FAST_DAILY.toCycle(readIndices(dir, time).get(0));
        final long forkIndex = RollCycles.FAST_DAILY.toIndex(cycleC, 1);
        final long certifiedDigest;
        final long expectedHalt;
        try (SingleChronicleQueue q = open(dir, time)) {
            expectedHalt = q.tableStoreGet(haltKey);
            certifiedDigest = OfflineQueueForkRepairer.cumulativePrefixHash64(q, forkIndex);
        }

        assertThrows(OfflineQueueForkRepairer.SimulatedCrashException.class,
                () -> OfflineQueueForkRepairer.forQueue(dir)
                        .inclusiveForkIndex(forkIndex)
                        .termEpoch(12)
                        .expectedPrefixDigest(certifiedDigest)
                        .clearKeys(haltKey)
                        .crashAfter(OfflineQueueForkRepairer.Phase.FORK_CYCLE_SWAPPED)
                        .repair());

        final File intentFile = new File(dir, "fork-repair.intent");
        final File quarantine = OfflineQueueForkRepairer.quarantineDir(dir, 12);
        final String validIntent = new String(Files.readAllBytes(intentFile.toPath()), StandardCharsets.ISO_8859_1);
        final java.util.Map<String, String> snapBefore = snapshotDirectoryTree(quarantine);

        // 1) Missing hasExpectedPrefixDigest line (certificate downgrade attempt):
        final String missingProofFlag = validIntent
                .replace("hasExpectedPrefixDigest=true", "")
                .replace("expectedPrefixDigest=" + certifiedDigest, "");
        Files.write(intentFile.toPath(), missingProofFlag.getBytes(StandardCharsets.ISO_8859_1));
        assertThrows(IllegalStateException.class, () -> OfflineQueueForkRepairer.resumePending(dir));
        assertThrows(IllegalStateException.class, () -> OfflineQueueForkRepairer.forQueue(dir)
                .inclusiveForkIndex(forkIndex).termEpoch(12).expectedPrefixDigest(certifiedDigest).clearKeys(haltKey).repair());

        // 2) Malformed hasExpectedPrefixDigest=corrupt:
        final String malformedProofFlag = validIntent.replace("hasExpectedPrefixDigest=true", "hasExpectedPrefixDigest=corrupt");
        Files.write(intentFile.toPath(), malformedProofFlag.getBytes(StandardCharsets.ISO_8859_1));
        assertThrows(IllegalStateException.class, () -> OfflineQueueForkRepairer.resumePending(dir));

        // 3) Corrupt unversioned/legacy intent missing required fields or containing unsafe path segment must refuse:
        final String legacyIntent = validIntent.replace("intentFormatVersion=2", "");
        Files.write(intentFile.toPath(), legacyIntent.getBytes(StandardCharsets.ISO_8859_1));
        IllegalStateException legacyRefused = assertThrows(IllegalStateException.class,
                () -> OfflineQueueForkRepairer.resumePending(dir));
        assertTrue(legacyRefused.getMessage().contains("expectedPrefixDigest")
                || legacyRefused.getMessage().contains("Legacy v1"), legacyRefused.getMessage());

        // Verify halt key, pending intent presence, and quarantine bytes remained 100% intact across all refusals!
        assertTrue(OfflineQueueForkRepairer.hasPendingRepair(dir));
        assertByteSnapshotsEqual(snapBefore, snapshotDirectoryTree(quarantine));
        assertEquals(expectedHalt, readRawTableKey(dir, haltKey));

        // Restore valid intent and verify clean completion:
        Files.write(intentFile.toPath(), validIntent.getBytes(StandardCharsets.ISO_8859_1));
        OfflineQueueForkRepairer.resumePending(dir);
        assertFalse(OfflineQueueForkRepairer.hasPendingRepair(dir));

        // 4) Absent metadata.cq4t must refuse immediately without skipping queue locks or mutating .cq4 files:
        final File noMetaDir = buildForkedHostA("absent-meta", time);
        BackgroundResourceReleaser.releasePendingResources();
        final File metaFile = new File(noMetaDir, "metadata.cq4t");
        assertTrue(metaFile.delete());
        final java.util.Map<String, String> noMetaBefore = snapshotDirectoryTree(noMetaDir);
        assertThrows(IllegalStateException.class, () -> OfflineQueueForkRepairer.forQueue(noMetaDir)
                .inclusiveForkIndex(forkIndex).termEpoch(13).repair());
        assertFalse(OfflineQueueForkRepairer.hasPendingRepair(noMetaDir));
        assertFalse(OfflineQueueForkRepairer.quarantineDir(noMetaDir, 13).exists());
        // Ignore only fork-repair.lock creation when comparing .cq4 files:
        noMetaBefore.remove("fork-repair.lock");
        java.util.Map<String, String> noMetaAfter = snapshotDirectoryTree(noMetaDir);
        noMetaAfter.remove("fork-repair.lock");
        assertByteSnapshotsEqual(noMetaBefore, noMetaAfter);
    }

    @Test
    void legacyV1IntentMigratesCleanlyOnUnambiguousRepairAndCertifiedBuilderResume() throws Exception {
        final String haltKey = "chronicle.replicationDivergentHaltIndex";
        final SetTimeProvider time = new SetTimeProvider(START_MS);

        // 1) Unambiguous legacy v1 intent WITHOUT clearKeys migrates to v2 automatically on resumePending:
        final File noClearDir = buildForkedHostA("v1-no-clear", time);
        final int c0 = RollCycles.FAST_DAILY.toCycle(readIndices(noClearDir, time).get(0));
        final long fork0 = RollCycles.FAST_DAILY.toIndex(c0, 1);
        assertThrows(OfflineQueueForkRepairer.SimulatedCrashException.class,
                () -> OfflineQueueForkRepairer.forQueue(noClearDir)
                        .inclusiveForkIndex(fork0)
                        .termEpoch(21)
                        .crashAfter(OfflineQueueForkRepairer.Phase.FORK_CYCLE_SWAPPED)
                        .repair());
        final File noClearIntent = new File(noClearDir, "fork-repair.intent");
        final File noClearQ = OfflineQueueForkRepairer.quarantineDir(noClearDir, 21);
        final String v1NoClear = buildV1IntentProperties(noClearDir, fork0, 21, c0, noClearQ, "");
        Files.write(noClearIntent.toPath(), v1NoClear.getBytes(StandardCharsets.ISO_8859_1));

        final OfflineQueueForkRepairer.RepairResult migrated = OfflineQueueForkRepairer.resumePending(noClearDir);
        assertTrue(migrated.resumed());
        assertFalse(OfflineQueueForkRepairer.hasPendingRepair(noClearDir));
        assertEquals(java.util.Arrays.asList("common-0", "common-1"), readAll(noClearDir, time, null));

        // 2) Legacy v1 intent WITH clearKeys refuses generic uncertified resumePending with documented recovery command,
        //    refuses wrong certificate without mutating halt/intent, then migrates v1->v2 and completes on certified resume:
        final File certDir = buildForkedHostA("v1-with-clear", time);
        final int c1 = RollCycles.FAST_DAILY.toCycle(readIndices(certDir, time).get(0));
        final long fork1 = RollCycles.FAST_DAILY.toIndex(c1, 1);
        final long certifiedDigest;
        final long expectedHalt;
        try (SingleChronicleQueue q = open(certDir, time)) {
            expectedHalt = q.tableStoreGet(haltKey);
            certifiedDigest = OfflineQueueForkRepairer.cumulativePrefixHash64(q, fork1);
        }
        assertThrows(OfflineQueueForkRepairer.SimulatedCrashException.class,
                () -> OfflineQueueForkRepairer.forQueue(certDir)
                        .inclusiveForkIndex(fork1)
                        .termEpoch(22)
                        .clearKeys(haltKey)
                        .crashAfter(OfflineQueueForkRepairer.Phase.FORK_CYCLE_SWAPPED)
                        .repair());
        final File certIntent = new File(certDir, "fork-repair.intent");
        final File certQ = OfflineQueueForkRepairer.quarantineDir(certDir, 22);
        final String v1WithClear = buildV1IntentProperties(certDir, fork1, 22, c1, certQ, haltKey);
        Files.write(certIntent.toPath(), v1WithClear.getBytes(StandardCharsets.ISO_8859_1));

        IllegalStateException refused = assertThrows(IllegalStateException.class,
                () -> OfflineQueueForkRepairer.resumePending(certDir));
        assertTrue(refused.getMessage().contains("Legacy v1 fork-repair.intent"), refused.getMessage());
        assertTrue(refused.getMessage().contains("expectedPrefixDigest"), refused.getMessage());
        assertTrue(OfflineQueueForkRepairer.hasPendingRepair(certDir));
        assertEquals(expectedHalt, readRawTableKey(certDir, haltKey));

        // Wrong certificate refuses BEFORE upgrading v1 intent or clearing halt:
        assertThrows(OfflineQueueForkRepairer.PrefixMismatchException.class,
                () -> OfflineQueueForkRepairer.forQueue(certDir)
                        .inclusiveForkIndex(fork1).termEpoch(22)
                        .expectedPrefixDigest(certifiedDigest ^ 0xBADCAFEEL)
                        .clearKeys(haltKey).repair());
        assertEquals(expectedHalt, readRawTableKey(certDir, haltKey));
        assertTrue(OfflineQueueForkRepairer.hasPendingRepair(certDir));

        // Valid certificate upgrades v1 -> v2, verifies prefix, clears halt, and completes:
        final OfflineQueueForkRepairer.RepairResult certRes = OfflineQueueForkRepairer.forQueue(certDir)
                .inclusiveForkIndex(fork1).termEpoch(22)
                .expectedPrefixDigest(certifiedDigest)
                .clearKeys(haltKey).repair();
        assertTrue(certRes.resumed());
        assertFalse(OfflineQueueForkRepairer.hasPendingRepair(certDir));
        assertEquals(-1L, readRawTableKey(certDir, haltKey));
        assertEquals(java.util.Arrays.asList("common-0", "common-1"), readAll(certDir, time, null));
    }

    private static String buildV1IntentProperties(File dir, long forkIndex, long termEpoch, int forkCycle,
                                                  File quarantineDir, String clearKeysCsv) throws IOException {
        java.util.Properties src = new java.util.Properties();
        try (java.io.InputStream in = Files.newInputStream(new File(dir, "fork-repair.intent").toPath())) {
            src.load(in);
        }
        StringBuilder sb = new StringBuilder();
        sb.append("# Legacy v1 fork-repair.intent (no intentFormatVersion)\n");
        sb.append("queueDir=").append(src.getProperty("queueDir").replace("\\", "\\\\").replace(":", "\\:")).append('\n');
        sb.append("inclusiveForkIndex=").append(forkIndex).append('\n');
        sb.append("termEpoch=").append(termEpoch).append('\n');
        sb.append("quarantineSubdir=").append(src.getProperty("quarantineSubdir", "term-" + termEpoch)).append('\n');
        sb.append("rollCycle=").append(src.getProperty("rollCycle")).append('\n');
        sb.append("rollCycleClass=").append(src.getProperty("rollCycleClass")).append('\n');
        sb.append("forkCycle=").append(forkCycle).append('\n');
        if (src.getProperty("forkCycleFile") != null)
            sb.append("forkCycleFile=").append(src.getProperty("forkCycleFile")).append('\n');
        if (src.getProperty("stagedFile") != null)
            sb.append("stagedFile=").append(src.getProperty("stagedFile")).append('\n');
        sb.append("quarantineFiles=").append(joinV1(src, "quarantineFiles")).append('\n');
        sb.append("retainedMinCycle=").append(src.getProperty("retainedMinCycle")).append('\n');
        sb.append("retainedMaxCycle=").append(src.getProperty("retainedMaxCycle")).append('\n');
        sb.append("indexKeys=").append(joinV1(src, "indexKeys")).append('\n');
        sb.append("cycleKeys=").append(joinV1(src, "cycleKeys")).append('\n');
        sb.append("clearKeys=").append(clearKeysCsv).append('\n');
        sb.append("nextIndexPrefixes=").append(joinV1(src, "nextIndexPrefixes")).append('\n');
        sb.append("phase=").append(src.getProperty("phase")).append('\n');
        return sb.toString();
    }

    private static String joinV1(java.util.Properties p, String prefix) {
        int count = Integer.parseInt(p.getProperty(prefix + ".count", "0"));
        List<String> items = new ArrayList<>(count);
        for (int i = 0; i < count; i++)
            items.add(p.getProperty(prefix + "." + i, ""));
        return String.join(",", items);
    }

    @ParameterizedTest
    @EnumSource(value = OfflineQueueForkRepairer.Phase.class, names = {"INTENT_RECORDED", "CYCLES_QUARANTINED",
            "LISTING_BOUNDS_REWRITTEN", "FORK_CYCLE_STAGED", "FORK_CYCLE_SWAPPED", "PREFIX_CERTIFIED", "TABLE_KEYS_REWOUND"})
    void separateJvmSigkillAtEveryPersistedPhaseHoldsLocksPreservesBytesOnWrongCertificateAndCompletesIdempotently(
            OfflineQueueForkRepairer.Phase killPhase) throws Exception {
        final String haltKey = "chronicle.replicationDivergentHaltIndex";
        final SetTimeProvider time = new SetTimeProvider(START_MS);
        final File dir = buildForkedHostA("sigkill-" + killPhase, time);
        final int cycleC = RollCycles.FAST_DAILY.toCycle(readIndices(dir, time).get(0));
        final long forkIndex = RollCycles.FAST_DAILY.toIndex(cycleC, 1);
        final long certifiedDigest;
        final long expectedHalt;
        try (SingleChronicleQueue q = open(dir, time)) {
            expectedHalt = q.tableStoreGet(haltKey);
            certifiedDigest = OfflineQueueForkRepairer.cumulativePrefixHash64(q, forkIndex);
        }
        BackgroundResourceReleaser.releasePendingResources();

        final File readyFile = tmp.resolve("ready-" + killPhase + ".marker").toFile();
        final String javaBin = new File(System.getProperty("java.home"), "bin/java").getAbsolutePath();
        final String cp = System.getProperty("java.class.path");
        final List<String> cmd = new ArrayList<>();
        cmd.add(javaBin);
        for (String arg : java.lang.management.ManagementFactory.getRuntimeMXBean().getInputArguments()) {
            if (arg.startsWith("--add-opens") || arg.startsWith("--add-exports"))
                cmd.add(arg);
        }
        cmd.add("-cp");
        cmd.add(cp);
        cmd.add(SigkillChildMain.class.getName());
        cmd.add(dir.getAbsolutePath());
        cmd.add(Long.toString(forkIndex));
        cmd.add(Long.toString(certifiedDigest));
        cmd.add(haltKey);
        cmd.add(killPhase.name());
        cmd.add(readyFile.getAbsolutePath());

        final Process child = new ProcessBuilder(cmd).redirectErrorStream(true).start();
        try {
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            while (!readyFile.isFile() && child.isAlive() && System.nanoTime() < deadline)
                Thread.sleep(10);
            if (!readyFile.isFile()) {
                java.io.ByteArrayOutputStream bos = new java.io.ByteArrayOutputStream(); byte[] buf = new byte[1024]; int n; while ((n = child.getInputStream().read(buf)) > 0) bos.write(buf, 0, n); String out = new String(bos.toByteArray(), StandardCharsets.UTF_8);
                fail("Child JVM exited before reaching phase " + killPhase + ": " + out);
            }

            // While child JVM is alive and holding fork-repair.lock + writeLock + appendLock:
            // 1) A second repairer is immediately refused:
            assertThrows(IllegalStateException.class, () -> OfflineQueueForkRepairer.forQueue(dir)
                    .inclusiveForkIndex(forkIndex).termEpoch(15).expectedPrefixDigest(certifiedDigest).clearKeys(haltKey).repair());
            // 2) Concurrent queue open/append is blocked by pending intent (or lock timeout if opened directly):
            assertThrows(IllegalStateException.class, () -> SingleChronicleQueueBuilder.binary(dir)
                    .rollCycle(RollCycles.FAST_DAILY).testBlockSize().timeProvider(time).timeoutMS(50).build());

            // Now deliver real OS SIGKILL (destroyForcibly) to the separate JVM!
            child.destroyForcibly();
            assertTrue(child.waitFor(10, TimeUnit.SECONDS), "Child JVM must terminate on destroyForcibly");
            assertNotEquals(0, child.exitValue());
        } finally {
            if (child.isAlive())
                child.destroyForcibly();
        }

        // On Windows process exit can precede release of the kernel's file lock.
        awaitRepairLockRelease(dir);

        // After SIGKILL: intent marker blocks normal queue open!
        assertTrue(OfflineQueueForkRepairer.hasPendingRepair(dir));
        assertThrows(IllegalStateException.class, () -> open(dir, time));
        if (killPhase.compareTo(OfflineQueueForkRepairer.Phase.TABLE_KEYS_REWOUND) < 0)
            assertEquals(expectedHalt, readRawTableKey(dir, haltKey), "Durable halt must remain intact before TABLE_KEYS_REWOUND");

        // Snapshot complete file contents (excluding fork-repair.lock and volatile lock words inside metadata.cq4t?
        // Note: on wrong-certificate rejection, validateCompatible rejects BEFORE mutating any roll/intent/quarantine file,
        // and unlocks writeLock/appendLock back to UNLOCKED; take snapshot after dead-lock cleanup or compare all non-lock files + halt key + roll bytes!)
        final File quarantine = OfflineQueueForkRepairer.quarantineDir(dir, 15);
        // Perform one wrong-certificate attempt first so dead-PID lock word cleanup settles to UNLOCKED, then snapshot EVERY file byte-for-byte
        // and prove a second wrong-certificate attempt leaves 100% of bytes (including metadata.cq4t!) completely identical!
        assertThrows(OfflineQueueForkRepairer.PrefixMismatchException.class, () -> OfflineQueueForkRepairer.forQueue(dir)
                .inclusiveForkIndex(forkIndex).termEpoch(15)
                .expectedPrefixDigest(certifiedDigest ^ 0xCAFEBABEDEADBEEFL).clearKeys(haltKey).repair());
        final java.util.Map<String, String> dirBytesBefore = snapshotDirectoryTree(dir);
        final java.util.Map<String, String> quarBytesBefore = quarantine.isDirectory()
                ? snapshotDirectoryTree(quarantine) : java.util.Collections.emptyMap();

        assertThrows(OfflineQueueForkRepairer.PrefixMismatchException.class, () -> OfflineQueueForkRepairer.forQueue(dir)
                .inclusiveForkIndex(forkIndex).termEpoch(15)
                .expectedPrefixDigest(certifiedDigest ^ 0x123456789ABCDEF0L).clearKeys(haltKey).repair());
        assertByteSnapshotsEqual(dirBytesBefore, snapshotDirectoryTree(dir));
        assertByteSnapshotsEqual(quarBytesBefore, quarantine.isDirectory()
                ? snapshotDirectoryTree(quarantine) : java.util.Collections.emptyMap());
        if (killPhase.compareTo(OfflineQueueForkRepairer.Phase.TABLE_KEYS_REWOUND) < 0)
            assertEquals(expectedHalt, readRawTableKey(dir, haltKey));

        // Valid resume + two valid retries: zero premature release and exactly one retained prefix!
        final OfflineQueueForkRepairer.RepairResult resumed = OfflineQueueForkRepairer.forQueue(dir)
                .inclusiveForkIndex(forkIndex).termEpoch(15)
                .expectedPrefixDigest(certifiedDigest).clearKeys(haltKey).repair();
        assertTrue(resumed.resumed());
        assertFalse(OfflineQueueForkRepairer.hasPendingRepair(dir));

        for (int attempt = 0; attempt < 2; attempt++) {
            final OfflineQueueForkRepairer.RepairResult retry = OfflineQueueForkRepairer.forQueue(dir)
                    .inclusiveForkIndex(forkIndex).termEpoch(15)
                    .expectedPrefixDigest(certifiedDigest).clearKeys(haltKey).repair();
            assertFalse(retry.resumed());
        }
        try (SingleChronicleQueue q = open(dir, time)) {
            assertEquals(-1L, q.tableStoreGet(haltKey));
        }
        assertEquals(java.util.Arrays.asList("common-0", "common-1"), readAll(dir, time, null));
    }

    private static long readRawTableKey(File dir, String key) {
        final File metaFile = new File(dir, "metadata.cq4t");
        final net.openhft.chronicle.queue.impl.TableStore<?> meta =
                net.openhft.chronicle.queue.impl.table.SingleTableBuilder.binary(
                        metaFile, net.openhft.chronicle.queue.impl.table.Metadata.NoMeta.INSTANCE).build();
        try (net.openhft.chronicle.core.values.LongValue val = meta.doWithExclusiveLock(ts -> ts.acquireValueFor(key))) {
            return val.getVolatileValue();
        } finally {
            net.openhft.chronicle.core.io.Closeable.closeQuietly(meta);
            BackgroundResourceReleaser.releasePendingResources();
        }
    }

    private static java.util.Map<String, String> snapshotDirectoryTree(File rootDir) throws IOException {
        final java.util.Map<String, String> map = new java.util.TreeMap<>();
        if (!rootDir.exists())
            return map;
        try (Stream<Path> walk = Files.walk(rootDir.toPath())) {
            for (Path p : (Iterable<Path>) walk::iterator) {
                if (Files.isRegularFile(p)) {
                    map.put(rootDir.toPath().relativize(p).toString(), sha256AndLengthOfCompleteFile(p));
                }
            }
        }
        return map;
    }

    private static String sha256AndLengthOfCompleteFile(Path file) throws IOException {
        try {
            final java.security.MessageDigest md = java.security.MessageDigest.getInstance("SHA-256");
            long total = 0L;
            final byte[] buf = new byte[65_536];
            try (java.io.InputStream in = Files.newInputStream(file)) {
                int n;
                while ((n = in.read(buf)) >= 0) {
                    if (n > 0) {
                        md.update(buf, 0, n);
                        total += n;
                    }
                }
            }
            final StringBuilder sb = new StringBuilder(96);
            sb.append("len=").append(total).append(":sha256=");
            for (byte b : md.digest())
                sb.append(String.format("%02x", b & 0xff));
            return sb.toString();
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static void assertByteSnapshotsEqual(java.util.Map<String, String> expected,
                                                 java.util.Map<String, String> actual) {
        assertEquals(expected.keySet(), actual.keySet(), "Snapshot file sets differ");
        for (java.util.Map.Entry<String, String> e : expected.entrySet()) {
            assertEquals(e.getValue(), actual.get(e.getKey()), "Complete file contents changed for " + e.getKey());
        }
    }

    public static final class SigkillChildMain {
        public static void main(String[] args) {
            // Deliberately invokes OfflineQueueForkRepairer first in a cold CLI JVM (regression guard for SCQMeta alias init)
            final File dir = new File(args[0]);
            final long forkIndex = Long.parseLong(args[1]);
            final long digest = Long.parseLong(args[2]);
            final String haltKey = args[3];
            final OfflineQueueForkRepairer.Phase targetPhase = OfflineQueueForkRepairer.Phase.valueOf(args[4]);
            final File readyFile = new File(args[5]);

            OfflineQueueForkRepairer.afterPhasePersistedHook = phase -> {
                if (phase == targetPhase) {
                    try {
                        Files.write(readyFile.toPath(), phase.name().getBytes(StandardCharsets.UTF_8));
                        Thread.sleep(60_000L);
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                }
            };
            OfflineQueueForkRepairer.forQueue(dir)
                    .inclusiveForkIndex(forkIndex)
                    .termEpoch(15)
                    .expectedPrefixDigest(digest)
                    .clearKeys(haltKey)
                    .repair();
        }
    }
}
