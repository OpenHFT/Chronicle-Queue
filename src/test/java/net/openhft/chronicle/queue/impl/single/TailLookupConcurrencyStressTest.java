/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import com.sun.management.ThreadMXBean;
import net.openhft.chronicle.bytes.Bytes;
import net.openhft.chronicle.bytes.MappedBytes;
import net.openhft.chronicle.bytes.MappedFile;
import net.openhft.chronicle.bytes.ref.BinaryTwoLongReference;
import net.openhft.chronicle.core.io.BackgroundResourceReleaser;
import net.openhft.chronicle.core.io.Closeable;
import net.openhft.chronicle.core.time.SetTimeProvider;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.rollcycles.SparseRollCycles;
import net.openhft.chronicle.wire.BinaryWire;
import net.openhft.chronicle.wire.DocumentContext;
import net.openhft.chronicle.wire.Sequence;
import net.openhft.chronicle.wire.Wire;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;

import java.lang.management.ManagementFactory;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ResourceLock(Resources.SYSTEM_PROPERTIES)
class TailLookupConcurrencyStressTest extends QueueTestCommon {
    private static final int XSPARSE_INDEX_COUNT = SparseRollCycles.HUGE_DAILY_XSPARSE.defaultIndexCount();
    private static final int XSPARSE_INDEX_SPACING = SparseRollCycles.HUGE_DAILY_XSPARSE.defaultIndexSpacing();
    private static final int POSITION_PERIOD = 1 << 16;

    @TempDir
    Path directory;

    private final String prevVerify = System.getProperty(RollCycleEncodeSequence.VERIFY_WRITE_POSITION);
    private final String prevLookup = System.getProperty(RollCycleEncodeSequence.SPARSE_TAIL_LOOKUP);

    @AfterEach
    void restoreProperties() {
        BackgroundResourceReleaser.releasePendingResources();
        restore(RollCycleEncodeSequence.VERIFY_WRITE_POSITION, prevVerify);
        restore(RollCycleEncodeSequence.SPARSE_TAIL_LOOKUP, prevLookup);
    }

    private static void restore(String key, String value) {
        if (value == null)
            System.clearProperty(key);
        else
            System.setProperty(key, value);
    }

    @Test
    void defaultModeAndEarlyAccessKeepOptionalVerificationCostsOffUnlessExplicitlyEnabled() {
        for (String ea : new String[]{null, "false", "true"}) {
            restore("chronicle.ea", ea);
            System.clearProperty(RollCycleEncodeSequence.VERIFY_WRITE_POSITION);
            System.clearProperty(RollCycleEncodeSequence.SPARSE_TAIL_LOOKUP);
            Bytes<?> backing = Bytes.allocateDirect(32);
            BinaryTwoLongReference ref = new BinaryTwoLongReference();
            ref.bytesStore(backing, 0, 16);
            try {
                RollCycleEncodeSequence seq = new RollCycleEncodeSequence(ref, XSPARSE_INDEX_COUNT, XSPARSE_INDEX_SPACING);
                assertFalse(seq.verifyWritePosition, "verifyWritePosition must default off (ea=" + ea + ")");
                assertFalse(seq.indexedTailLookup, "indexedTailLookup must default off (ea=" + ea + ")");
                assertFalse(seq.readerTailLookup, "readerTailLookup must default off (ea=" + ea + ")");
            } finally {
                Closeable.closeQuietly(ref);
                backing.releaseLast();
            }
        }
        System.clearProperty("chronicle.ea");
    }

    @Test
    void writerModeConcurrentMoveToEndNeverReturnsMinusOneAndMeasuresPhases() throws Exception {
        System.setProperty(RollCycleEncodeSequence.VERIFY_WRITE_POSITION, "true");
        System.setProperty(RollCycleEncodeSequence.SPARSE_TAIL_LOOKUP, "writer");

        final int readerThreads = 3;
        final int totalRecords = 6_000;
        final byte[] payload = new byte[384];
        ExecutorService pool = Executors.newFixedThreadPool(readerThreads + 1);
        AtomicBoolean done = new AtomicBoolean(false);
        AtomicLong minusOneCount = new AtomicLong();
        AtomicLong validLookups = new AtomicLong();
        AtomicLong totalLookupNs = new AtomicLong();
        CountDownLatch ready = new CountDownLatch(readerThreads);
        CountDownLatch go = new CountDownLatch(1);
        CountDownLatch readersFinished = new CountDownLatch(readerThreads);
        SetTimeProvider clock = new SetTimeProvider(0);

        long initStartNs = System.nanoTime();
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(directory.resolve("writer-stress").toFile())
                .rollCycle(SparseRollCycles.HUGE_DAILY_XSPARSE)
                .timeProvider(clock)
                .testBlockSize()
                .build()) {
            long initNs = System.nanoTime() - initStartNs;

            CompletableFuture<SingleChronicleQueueStore> storeReady = new CompletableFuture<>();
            AtomicLong rollNs = new AtomicLong();
            Future<?> writer = pool.submit(() -> {
                try (StoreAppender appender = (StoreAppender) queue.createAppender()) {
                    appender.writeText("seed-0");
                    storeReady.complete(appender.store);
                    assertTrue(ready.await(10, TimeUnit.SECONDS));
                    go.countDown();
                    try {
                        for (int i = 1; i <= totalRecords; i++) {
                            appender.writeBytes(b -> b.write(payload));
                        }
                    } finally {
                        done.set(true);
                        // Rolling releases the store, including its sequence reference. A reader may still be inside moveToEndForRead.
                        assertTrue(readersFinished.await(10, TimeUnit.SECONDS), "Readers still using the previous store");
                    }
                    long tRoll = System.nanoTime();
                    clock.advanceMillis(86_400_000L);
                    appender.writeText("rolled-record");
                    rollNs.set(System.nanoTime() - tRoll);
                }
                return null;
            });

            final SingleChronicleQueueStore store = storeReady.get(10, TimeUnit.SECONDS);

            List<Future<?>> readers = new ArrayList<>();
            for (int r = 0; r < readerThreads; r++) {
                readers.add(pool.submit(() -> {
                    try (MappedBytes bytes = store.bytes()) {
                        bytes.readLimitToCapacity();
                        Wire wire = new BinaryWire(bytes);
                        wire.usePadding(store.dataVersion() > 0);
                        ready.countDown();
                        go.await(10, TimeUnit.SECONDS);
                        long maxSeen = 0;
                        long localNs = 0;
                        while (!done.get()) {
                            long t0 = System.nanoTime();
                            long seq = store.moveToEndForRead(wire);
                            localNs += System.nanoTime() - t0;
                            if (seq < 0) {
                                minusOneCount.incrementAndGet();
                            } else {
                                assertTrue(seq >= maxSeen, "Non-monotonic moveToEnd sequence");
                                maxSeen = seq;
                                validLookups.incrementAndGet();
                            }
                        }
                        totalLookupNs.addAndGet(localNs);
                    } finally {
                        readersFinished.countDown();
                    }
                    return null;
                }));
            }

            writer.get(30, TimeUnit.SECONDS);
            for (Future<?> f : readers) {
                f.get(15, TimeUnit.SECONDS);
            }

            assertTrue(validLookups.get() > 0, "Expected concurrent moveToEnd lookups");
            System.out.printf("phaseMetrics mode=writer initNs=%d rollNs=%d contendedLookups=%d avgContendedLookupNs=%d%n",
                    initNs, rollNs.get(), validLookups.get(), totalLookupNs.get() / validLookups.get());
            assertEquals(0L, minusOneCount.get(),
                    "moveToEndForRead spuriously returned -1 under live writer contention (" +
                            minusOneCount.get() + " failures in " + (validLookups.get() + minusOneCount.get()) + " calls)");
        } finally {
            pool.shutdownNow();
            pool.awaitTermination(10, TimeUnit.SECONDS);
        }
    }

    @Test
    void writerModeGetSequenceAtNeverReturnsNotFoundDuringPublication() throws Exception {
        System.setProperty(RollCycleEncodeSequence.VERIFY_WRITE_POSITION, "true");
        System.setProperty(RollCycleEncodeSequence.SPARSE_TAIL_LOOKUP, "writer");

        final int readerThreads = 3;
        ExecutorService pool = Executors.newFixedThreadPool(readerThreads + 1);
        Bytes<?> backing = Bytes.allocateDirect(32);
        BinaryTwoLongReference ref = new BinaryTwoLongReference();
        ref.bytesStore(backing, 0, 16);
        RollCycleEncodeSequence seqTracker = new RollCycleEncodeSequence(ref, XSPARSE_INDEX_COUNT, XSPARSE_INDEX_SPACING);

        long initialPos = 80_000L;
        ref.setOrderedValue(initialPos);
        seqTracker.setSequence(1L, initialPos);

        AtomicBoolean done = new AtomicBoolean(false);
        AtomicLong spuriousNotFound = new AtomicLong();
        AtomicLong checks = new AtomicLong();
        CountDownLatch firstRead = new CountDownLatch(readerThreads);
        CountDownLatch go = new CountDownLatch(1);

        try {
            List<Future<?>> readers = new ArrayList<>();
            for (int r = 0; r < readerThreads; r++) {
                readers.add(pool.submit(() -> {
                    assertTrue(go.await(10, TimeUnit.SECONDS));
                    boolean first = true;
                    while (!done.get()) {
                        long pos = ref.getVolatileValue();
                        long s = seqTracker.getSequenceAt(pos);
                        if (s == Sequence.NOT_FOUND) {
                            spuriousNotFound.incrementAndGet();
                        } else {
                            checks.incrementAndGet();
                        }
                        if (first) {
                            firstRead.countDown();
                            first = false;
                        }
                    }
                    return null;
                }));
            }

            Future<?> writer = pool.submit(() -> {
                long pos = initialPos;
                for (long seq = 2; seq <= 40_000; seq++) {
                    pos += 512L;
                    ref.setOrderedValue(pos);
                    seqTracker.setSequence(seq, pos);
                    if (seq == 2) {
                        // A fast writer can finish the entire burst before a reader gets scheduled.
                        go.countDown();
                        assertTrue(firstRead.await(10, TimeUnit.SECONDS), "Readers did not observe the first publication");
                    }
                }
                done.set(true);
                return null;
            });

            writer.get(15, TimeUnit.SECONDS);
            for (Future<?> f : readers) {
                f.get(10, TimeUnit.SECONDS);
            }

            assertTrue(checks.get() > 0);
            assertEquals(0L, spuriousNotFound.get(),
                    "getSequenceAt spuriously returned Sequence.NOT_FOUND " + spuriousNotFound.get() + " times");
        } finally {
            done.set(true);
            pool.shutdownNow();
            pool.awaitTermination(5, TimeUnit.SECONDS);
            Closeable.closeQuietly(ref);
            backing.releaseLast();
        }
    }

    @Test
    void readerModeLaggingReaderDoesNotDropWriterAnchor() throws Exception {
        System.setProperty(RollCycleEncodeSequence.VERIFY_WRITE_POSITION, "true");
        System.setProperty(RollCycleEncodeSequence.SPARSE_TAIL_LOOKUP, "reader");

        ExecutorService pool = Executors.newFixedThreadPool(2);
        MappedFile mappedFile = MappedFile.mappedFile(directory.resolve("anchor.cq4").toFile(), 1 << 20);
        Bytes<?> backing = Bytes.allocateDirect(32);
        BinaryTwoLongReference ref = new BinaryTwoLongReference();
        ref.bytesStore(backing, 0, 16);

        try {
            int lostWriterAnchors = 0;
            final int rounds = 400;
            for (int round = 0; round < rounds; round++) {
                AtomicReference<RollCycleEncodeSequence.TailPosition> queueTail = new AtomicReference<>();
                RollCycleEncodeSequence writerSeq = new RollCycleEncodeSequence(ref, XSPARSE_INDEX_COUNT, XSPARSE_INDEX_SPACING);
                RollCycleEncodeSequence readerSeq = new RollCycleEncodeSequence(ref, XSPARSE_INDEX_COUNT, XSPARSE_INDEX_SPACING);
                writerSeq.shareTailPosition(mappedFile, queueTail);
                readerSeq.shareTailPosition(mappedFile, queueTail);

                final long laggingPos = 70_000L;
                final long laggingSeq = 10L;
                final long writerPos = 220_000L;
                final long writerSeqNum = 100L;
                ref.setOrderedValue(writerPos);

                CyclicBarrier barrier = new CyclicBarrier(2);
                Future<?> rTask = pool.submit(() -> {
                    barrier.await(5, TimeUnit.SECONDS);
                    readerSeq.rememberPosition(laggingPos, laggingSeq);
                    return null;
                });
                Future<?> wTask = pool.submit(() -> {
                    barrier.await(5, TimeUnit.SECONDS);
                    writerSeq.setSequence(writerSeqNum, writerPos);
                    return null;
                });
                rTask.get(5, TimeUnit.SECONDS);
                wTask.get(5, TimeUnit.SECONDS);

                if (readerSeq.getSequenceAt(writerPos) != writerSeqNum) {
                    lostWriterAnchors++;
                }
            }
            assertEquals(0, lostWriterAnchors,
                    "Lagging reader overwrote or dropped writer's higher tail anchor in " + lostWriterAnchors + "/" + rounds + " rounds");
        } finally {
            pool.shutdownNow();
            pool.awaitTermination(5, TimeUnit.SECONDS);
            Closeable.closeQuietly(ref, mappedFile);
            backing.releaseLast();
        }
    }

    /**
     * Regression test for Codex Review Finding F-03:
     * 1. Within one MappedFile mapping, a delayed lower writer/updater must NEVER replace a higher position.
     * 2. A publisher paused after advancing writePosition (before publishing sequence) must not block other
     *    updaters or readers — moveToEndForRead falls back deterministically within bounded time.
     * 3. Reacquiring a new MappedFile after file replacement at the same path establishes the replacement's
     *    lower position cleanly, and a lagging reader still holding the older replaced MappedFile cannot clobber it.
     */
    @Test
    void delayedLowerUpdaterPausedPublisherAndReacquiredReplacementBehaveMonotonicallyWithBoundedProgress() throws Exception {
        System.setProperty(RollCycleEncodeSequence.VERIFY_WRITE_POSITION, "true");
        System.setProperty(RollCycleEncodeSequence.SPARSE_TAIL_LOOKUP, "reader");

        MappedFile mfOld = MappedFile.mappedFile(directory.resolve("monotonic-old.cq4").toFile(), 1 << 20);
        MappedFile mfNew = MappedFile.mappedFile(directory.resolve("monotonic-new.cq4").toFile(), 1 << 20);
        Bytes<?> backing = Bytes.allocateDirect(32);
        BinaryTwoLongReference ref = new BinaryTwoLongReference();
        ref.bytesStore(backing, 0, 16);

        try {
            AtomicReference<RollCycleEncodeSequence.TailPosition> queueTail = new AtomicReference<>();
            RollCycleEncodeSequence olderStoreSeq = new RollCycleEncodeSequence(ref, XSPARSE_INDEX_COUNT, XSPARSE_INDEX_SPACING);
            olderStoreSeq.shareTailPosition(mfOld, queueTail);

            // Seed initial anchor at 90,000, then advance to 260,000 (seq 90), then simulate delayed lower writer at 140,000 (seq 20).
            ref.setOrderedValue(260_000L);
            olderStoreSeq.setSequence(10L, 90_000L);
            olderStoreSeq.setSequence(90L, 260_000L);
            assertEquals(260_000L, queueTail.get().position);

            // Delayed lower updater on the SAME mapping attempts to publish 140,000 < 260,000: anchor must stay 260,000!
            olderStoreSeq.rememberPosition(140_000L, 20L);
            assertEquals(260_000L, queueTail.get().position,
                    "Delayed lower updater rewound shared TailPosition within the same MappedFile");
            // Even if setSequence is called with a lower position on the same mapping (overwriting the packed word
            // WITHOUT restoring it!), shared TailPosition anchor must NOT rewind and getSequenceAt(260,000) must
            // never return the stale sequence 20.
            olderStoreSeq.setSequence(20L, 140_000L);
            assertEquals(260_000L, queueTail.get().position,
                    "Delayed lower writer rewound shared TailPosition anchor within the same MappedFile");
            assertTrue(olderStoreSeq.getSequenceAt(260_000L) < 0,
                    "Stale packed sequence word must trigger fallback (< 0), never return older sequence 20");
            // And even when low 16 position bits collide across a 64 KiB wrap (260,000 - 65,536 = 194,464),
            // anchor.sequence (90) rejects wrapped stale sequence (35) without restoring the packed word!
            olderStoreSeq.setSequence(35L, 260_000L - POSITION_PERIOD);
            assertEquals(Sequence.NOT_FOUND, olderStoreSeq.getSequenceAt(260_000L),
                    "Colliding wrapped delayed sequence word must be rejected by monotonic anchor sequence");

            // Reacquire after file replacement: newer RollCycleEncodeSequence on mfNew establishes lower position 75,000!
            RollCycleEncodeSequence newerStoreSeq = new RollCycleEncodeSequence(ref, XSPARSE_INDEX_COUNT, XSPARSE_INDEX_SPACING);
            newerStoreSeq.shareTailPosition(mfNew, queueTail);
            ref.setOrderedValue(75_000L);
            newerStoreSeq.setSequence(4L, 75_000L);
            assertEquals(mfNew, queueTail.get().get());
            assertEquals(75_000L, queueTail.get().position);
            assertEquals(4L, newerStoreSeq.getSequenceAt(75_000L));

            // Lagging reader still draining unclosed older mapping mfOld must NOT clobber newer mfNew's anchor!
            olderStoreSeq.rememberPosition(310_000L, 120L);
            assertEquals(mfNew, queueTail.get().get(), "Lagging reader on replaced mapping clobbered newer mapping's anchor");
            assertEquals(75_000L, queueTail.get().position);
            assertEquals(4L, newerStoreSeq.getSequenceAt(75_000L));
        } finally {
            Closeable.closeQuietly(ref, mfOld, mfNew);
            backing.releaseLast();
        }

        // Verify bounded progress when publisher pauses indefinitely after updating writePosition (before setSequence).
        Path pausedDir = directory.resolve("paused-publisher");
        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch writerPaused = new CountDownLatch(1);
        CountDownLatch releaseWriter = new CountDownLatch(1);
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(pausedDir.toFile())
                .rollCycle(SparseRollCycles.HUGE_DAILY_XSPARSE)
                .timeProvider(new SetTimeProvider(0))
                .testBlockSize()
                .build()) {
            Future<?> writerFuture = pool.submit(() -> {
                try (StoreAppender out = (StoreAppender) queue.createAppender()) {
                    out.writeText("rec-0");
                    out.writeBytes(b -> b.writeSkip(POSITION_PERIOD));
                    Field seqField = SingleChronicleQueueStore.class.getDeclaredField("sequence");
                    seqField.setAccessible(true);
                    SCQIndexing idx = out.store.indexing;
                    RollCycleEncodeSequence intercept = new RollCycleEncodeSequence(idx.writePosition, idx.indexCount(), idx.indexSpacing()) {
                        @Override
                        public void setSequence(long sequence, long position) {
                            if (sequence == 2) {
                                writerPaused.countDown();
                                try {
                                    assertTrue(releaseWriter.await(15, TimeUnit.SECONDS));
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                    throw new AssertionError(e);
                                }
                            }
                            super.setSequence(sequence, position);
                        }
                    };
                    seqField.set(out.store, intercept);
                    idx.sequence = intercept;
                    out.writeText("rec-2-paused");
                }
                return null;
            });

            assertTrue(writerPaused.await(10, TimeUnit.SECONDS));
            // While writer is paused before setSequence(2, pos), a separate reader queue and tailer must make bounded progress!
            try (SingleChronicleQueue readerQueue = SingleChronicleQueueBuilder.binary(pausedDir.toFile())
                    .rollCycle(SparseRollCycles.HUGE_DAILY_XSPARSE)
                    .timeProvider(new SetTimeProvider(0))
                    .testBlockSize()
                    .readOnly(true)
                    .build();
                 StoreTailer tailer = (StoreTailer) readerQueue.createTailer()) {
                long t0 = System.nanoTime();
                assertEquals(2L, readerQueue.lastIndex());
                assertEquals(3L, tailer.toEnd().index());
                long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
                assertTrue(elapsedMs < 2_000L, "Expected bounded fallback while publisher paused, took " + elapsedMs + " ms");
            } finally {
                releaseWriter.countDown();
                writerFuture.get(10, TimeUnit.SECONDS);
            }
        } finally {
            releaseWriter.countDown();
            pool.shutdownNow();
            pool.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void disabledScanIndexedWriterAndReaderModesAgreeWithFullLinearScanAcrossMultipleWraps() throws Exception {
        String[][] modes = new String[][]{
                {null, null},
                {"false", "reader"},
                {"true", null},
                {"true", "indexed"},
                {"true", "writer"},
                {"true", "reader"}
        };

        Path wrapDir = directory.resolve("wrap-compare");
        final int recordCount = 90;
        try (SingleChronicleQueue writeQueue = SingleChronicleQueueBuilder.binary(wrapDir.toFile())
                .rollCycle(SparseRollCycles.HUGE_DAILY_XSPARSE)
                .timeProvider(new SetTimeProvider(0))
                .testBlockSize()
                .build();
             StoreAppender appender = (StoreAppender) writeQueue.createAppender()) {
            // Write 90 records spanning > 3 full 64 KiB positionMask wraps
            for (int i = 0; i < recordCount; i++) {
                final int id = i;
                appender.writeBytes(b -> {
                    b.writeInt(id);
                    b.writeSkip(2_400);
                });
            }
        }
        BackgroundResourceReleaser.releasePendingResources();

        for (String[] mode : modes) {
            restore(RollCycleEncodeSequence.VERIFY_WRITE_POSITION, mode[0]);
            restore(RollCycleEncodeSequence.SPARSE_TAIL_LOOKUP, mode[1]);
            try (SingleChronicleQueue ro = SingleChronicleQueueBuilder.binary(wrapDir.toFile())
                    .rollCycle(SparseRollCycles.HUGE_DAILY_XSPARSE)
                    .timeProvider(new SetTimeProvider(0))
                    .testBlockSize()
                    .readOnly(true)
                    .build();
                 ExcerptTailer tailer = ro.createTailer()) {
                // Independent full linear scan from start
                int linearCount = 0;
                long lastLinearIndex = -1L;
                while (true) {
                    try (DocumentContext dc = tailer.readingDocument()) {
                        if (!dc.isPresent())
                            break;
                        assertEquals(linearCount, dc.wire().bytes().readInt());
                        lastLinearIndex = dc.index();
                        linearCount++;
                    }
                }
                assertEquals(recordCount, linearCount, "Lost records in mode " + Arrays.toString(mode));
                assertEquals(lastLinearIndex, ro.lastIndex(), "lastIndex mismatch vs linear scan in mode " + Arrays.toString(mode));
                assertEquals(lastLinearIndex + 1L, tailer.toEnd().index(), "toEnd mismatch vs linear scan in mode " + Arrays.toString(mode));
            }
        }
    }

    @Test
    void steadyStateWithinWindowAllocatesZeroHeapBytesAndDisabledModeAllocatesZeroAcrossWraps() throws Exception {
        MappedFile mappedFile = MappedFile.mappedFile(directory.resolve("alloc.cq4").toFile(), 1 << 20);
        Bytes<?> backing = Bytes.allocateDirect(32);
        BinaryTwoLongReference ref = new BinaryTwoLongReference();
        ref.bytesStore(backing, 0, 16);

        ThreadMXBean threadBean = (ThreadMXBean) ManagementFactory.getThreadMXBean();
        boolean enabled = threadBean.isThreadAllocatedMemoryEnabled();
        try {
            // 1. Default disabled mode: 0 bytes allocated even across 10,000 period crossings!
            System.clearProperty(RollCycleEncodeSequence.VERIFY_WRITE_POSITION);
            System.clearProperty(RollCycleEncodeSequence.SPARSE_TAIL_LOOKUP);
            RollCycleEncodeSequence disabledSeq = new RollCycleEncodeSequence(ref, XSPARSE_INDEX_COUNT, XSPARSE_INDEX_SPACING);
            long pos = 80_000L;
            long sum = 0;
            for (int i = 1; i <= 5_000; i++) {
                pos += 70_000L;
                ref.setOrderedValue(pos);
                disabledSeq.setSequence(i, pos);
                sum += disabledSeq.getSequenceAt(pos);
            }
            if (!enabled)
                threadBean.setThreadAllocatedMemoryEnabled(true);
            @SuppressWarnings("deprecation") // threadId() is unavailable on Java 8.
            long threadId = Thread.currentThread().getId();
            // Some VMs allocate when reading the counter. Measure one empty interval.
            threadBean.getThreadAllocatedBytes(threadId);
            long start = threadBean.getThreadAllocatedBytes(threadId);
            long counterCost = threadBean.getThreadAllocatedBytes(threadId) - start;
            assertTrue(start >= 0 && counterCost >= 0);
            long b0 = threadBean.getThreadAllocatedBytes(threadId);
            for (int i = 5_001; i <= 15_000; i++) {
                pos += 70_000L;
                ref.setOrderedValue(pos);
                disabledSeq.setSequence(i, pos);
                sum += disabledSeq.getSequenceAt(pos);
            }
            long disabledAlloc = threadBean.getThreadAllocatedBytes(threadId) - b0;
            assertEquals(counterCost, disabledAlloc, "Disabled lookup mode must allocate 0 bytes across wraps");

            // 2. Reader mode steady-state within half-period window: 0 bytes allocated across 10,000 writes!
            System.setProperty(RollCycleEncodeSequence.VERIFY_WRITE_POSITION, "true");
            System.setProperty(RollCycleEncodeSequence.SPARSE_TAIL_LOOKUP, "reader");
            AtomicReference<RollCycleEncodeSequence.TailPosition> queueTail = new AtomicReference<>();
            RollCycleEncodeSequence readerSeq = new RollCycleEncodeSequence(ref, XSPARSE_INDEX_COUNT, XSPARSE_INDEX_SPACING);
            readerSeq.shareTailPosition(mappedFile, queueTail);

            long basePos = 100_000L;
            ref.setOrderedValue(basePos);
            readerSeq.setSequence(1L, basePos);
            for (int i = 2; i <= 5_000; i++) {
                long p = basePos + (i % 16_000);
                ref.setOrderedValue(p);
                readerSeq.setSequence(i, p);
                sum += readerSeq.getSequenceAt(p);
            }
            long b1 = threadBean.getThreadAllocatedBytes(threadId);
            for (int i = 5_001; i <= 15_000; i++) {
                // Monotonic 2-byte steps within the 32 KiB half-period window: zero anchor refreshes needed!
                long p = basePos + (i - 5_000) * 2L;
                ref.setOrderedValue(p);
                readerSeq.setSequence(i, p);
                sum += readerSeq.getSequenceAt(p);
            }
            long withinWindowAlloc = threadBean.getThreadAllocatedBytes(threadId) - b1;
            assertTrue(sum > 0);
            assertEquals(counterCost, withinWindowAlloc,
                    "Reader mode within half-period window must allocate 0 bytes");
        } finally {
            if (!enabled)
                threadBean.setThreadAllocatedMemoryEnabled(false);
            Closeable.closeQuietly(ref, mappedFile);
            backing.releaseLast();
        }
    }

    /**
     * Regression test for Round-2 Review Finding (QUEUE-120 / QUEUE-190):
     * 1. Verifies that StoreAppender holds queue.writeLock() while publishing writePosition + setSequence.
     * 2. Injects a delayed older publication directly into the packed writePositionAndSequence word AFTER a
     *    64 KiB position wrap (both with colliding low position bits pos_head - POSITION_PERIOD and non-colliding
     *    older positions) WITHOUT restoring the packed word, proving scan-equivalent results for lastIndex(),
     *    lastSequenceNumber(tailer), store.moveToEndForRead(wire), tailer.toEnd().index(), and moveToIndex(last)
     *    across sparseTailLookup = off (null), "indexed", "writer", and "reader".
     */
    @Test
    void writerSerializationAndDelayedOlderPackedWordAfterWrapYieldScanEquivalentResultsAcrossModes() throws Exception {
        String[] lookupModes = new String[]{null, "indexed", "writer", "reader"};
        for (int m = 0; m < lookupModes.length; m++) {
            String lookup = lookupModes[m];
            System.setProperty(RollCycleEncodeSequence.VERIFY_WRITE_POSITION, "true");
            restore(RollCycleEncodeSequence.SPARSE_TAIL_LOOKUP, lookup);

            Path modeDir = directory.resolve("delayed-wrap-" + (lookup == null ? "off" : lookup));
            try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(modeDir.toFile())
                    .rollCycle(SparseRollCycles.HUGE_DAILY_XSPARSE)
                    .timeProvider(new SetTimeProvider(0))
                    .testBlockSize()
                    .build();
                 StoreAppender appender = (StoreAppender) queue.createAppender();
                 StoreTailer tailer = (StoreTailer) queue.createTailer()) {

                // 1. Confirm StoreAppender holds queue.writeLock() while writing a document and updating sequence
                try (DocumentContext dc = appender.writingDocument()) {
                    assertTrue(queue.writeLock().locked(),
                            "StoreAppender must hold queue.writeLock() across writePosition + setSequence publication");
                    dc.wire().write("msg").text("rec-0");
                }
                // Record 1: advance by POSITION_PERIOD - 4 so Record 2 lands at pos1 + POSITION_PERIOD (exact low-bit wrap!)
                appender.writeBytes(b -> b.writeSkip(POSITION_PERIOD - Integer.BYTES));
                long pos1 = appender.store.writePosition();
                appender.writeText("rec-2-wrapped-head");
                long pos2 = appender.store.writePosition();
                assertEquals(POSITION_PERIOD, pos2 - pos1, "Expected exact 64 KiB low-bit collision across wrap");
                long expectedLastIndex = appender.lastIndexAppended();
                long expectedLastSeq = queue.rollCycle().toSequenceNumber(expectedLastIndex);
                assertEquals(2L, expectedLastSeq);

                // 2. Inject delayed older publication with COLLIDING low 16 position bits (pos1 & 0xFFFF == pos2 & 0xFFFF)
                //    into the packed sequence word WITHOUT restoring pos2!
                appender.store.indexing.sequence.setSequence(1L, pos1);
                assertScanEquivalentAfterDelayedPackedWord(queue, appender.store, tailer, expectedLastIndex, expectedLastSeq,
                        "colliding-wrap mode=" + lookup);

                // 3. Append Record 3 and inject delayed older publication with NON-COLLIDING low bits (pos1 + 64)
                appender.writeText("rec-3-after-wrap");
                long expectedLastIndex3 = appender.lastIndexAppended();
                long expectedLastSeq3 = queue.rollCycle().toSequenceNumber(expectedLastIndex3);
                assertEquals(3L, expectedLastSeq3);
                appender.store.indexing.sequence.setSequence(0L, 128L);
                assertScanEquivalentAfterDelayedPackedWord(queue, appender.store, tailer, expectedLastIndex3, expectedLastSeq3,
                        "non-colliding-older mode=" + lookup);
            }
            BackgroundResourceReleaser.releasePendingResources();
        }
    }

    private static void assertScanEquivalentAfterDelayedPackedWord(SingleChronicleQueue queue,
                                                                   SingleChronicleQueueStore store,
                                                                   StoreTailer tailer,
                                                                   long expectedLastIndex,
                                                                   long expectedLastSeq,
                                                                   String context) throws Exception {
        assertEquals(expectedLastIndex, queue.lastIndex(), "queue.lastIndex() mismatch (" + context + ")");
        try (StoreTailer unpositioned = (StoreTailer) queue.createTailer()) {
            assertEquals(expectedLastSeq, store.lastSequenceNumber(unpositioned),
                    "store.lastSequenceNumber(unpositioned) mismatch (" + context + ")");
        }
        try (MappedBytes raw = store.bytes()) {
            raw.readLimitToCapacity();
            Wire wire = new BinaryWire(raw);
            wire.usePadding(store.dataVersion() > 0);
            assertEquals(expectedLastSeq + 1L, store.moveToEndForRead(wire),
                    "store.moveToEndForRead(wire) mismatch (" + context + ")");
        }
        assertEquals(expectedLastIndex + 1L, tailer.toEnd().index(), "tailer.toEnd().index() mismatch (" + context + ")");
        assertTrue(tailer.moveToIndex(expectedLastIndex), "tailer.moveToIndex(last) failed (" + context + ")");
        try (DocumentContext dc = tailer.readingDocument()) {
            assertTrue(dc.isPresent(), "Expected final committed document (" + context + ")");
            assertEquals(expectedLastIndex, dc.index());
        }
    }
}
