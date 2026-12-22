/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.core.OS;
import net.openhft.chronicle.core.values.LongArrayValues;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.wire.DocumentContext;
import net.openhft.chronicle.wire.Wire;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

class ReadOnlyIndexSearchTest extends QueueTestCommon {
    @TempDir
    Path directory;

    @Test
    void denseAndHoleyLookupsLeaveBothMappedLevelsUnchanged() throws Exception {
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(directory.toFile())
                .testBlockSize().indexCount(8).indexSpacing(1).build();
             StoreAppender writer = (StoreAppender) queue.createAppender()) {
            long[] positions = new long[31];
            for (int i = 0; i < positions.length; i++) {
                writer.writeText("event-" + i);
                positions[i] = writer.store.writePosition();
            }
            // Establish the order independently of position lookup.
            try (StoreTailer reader = (StoreTailer) queue.createTailer()) {
                for (int i = 0; i < positions.length; i++)
                    assertEquals("event-" + i, reader.readText());
                assertNull(reader.readText());
            }
            SCQIndexing indexing = writer.store.indexing;
            Wire wire = writer.wireForIndex();
            Method root = SCQIndexing.class.getDeclaredMethod("getIndex2index", Wire.class);
            root.setAccessible(true);
            LongArrayValues primary = (LongArrayValues) root.invoke(indexing, wire);
            assertEquals(4, primary.getUsed());
            Method block = SCQIndexing.class.getDeclaredMethod("arrayForAddress", Wire.class, long.class);
            block.setAccessible(true);
            long[] addresses = snapshot(primary);
            for (int phase = 0; phase < 3; phase++) {
                if (phase == 1) {
                    // The binary-search midpoint is zero but valid entries follow it.
                    LongArrayValues secondary = (LongArrayValues) block.invoke(indexing, wire, addresses[2]);
                    secondary.setValueAt(3, 0);
                    secondary.setValueAt(6, 0);
                }
                if (phase == 2)
                    primary.setValueAt(1, 0);
                long[] expected = snapshot(primary);
                long[][] slots = new long[addresses.length][];
                for (int i = 0; i < slots.length; i++)
                    slots[i] = snapshot((LongArrayValues) block.invoke(indexing, wire, addresses[i]));
                long published = writer.store.writePosition();
                for (int repeat = 0; repeat < 3; repeat++) {
                    for (int i = positions.length - 1; i >= 0; i--)
                        assertEquals(i, indexing.sequenceForPosition(writer, positions[i], true));
                    assertEquals(positions.length - 1, indexing.sequenceForPosition(writer, Long.MAX_VALUE, true));
                }
                assertEquals(published, writer.store.writePosition());
                assertArrayEquals(expected, snapshot(primary), "a read allocated a missing secondary index");
                for (int i = 0; i < slots.length; i++)
                    assertArrayEquals(slots[i], snapshot((LongArrayValues) block.invoke(indexing, wire, addresses[i])));
            }
        }
    }

    @Test
    void pausedSecondaryBlockPublicationLeavesWriterWithExclusiveOwnershipUnderConcurrentReaders() throws Exception {
        assumeFalse(OS.isWindows());
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(directory.toFile())
                .testBlockSize().indexCount(8).indexSpacing(1).build();
             StoreAppender writer = (StoreAppender) queue.createAppender()) {
            for (int i = 0; i < 16; i++) {
                try (DocumentContext dc = writer.writingDocument()) {
                    dc.wire().getValueOut().text("paused-pub-" + i);
                }
            }

            SCQIndexing indexing = writer.store.indexing;
            Wire writerWire = writer.wireForIndex();
            Method root = SCQIndexing.class.getDeclaredMethod("getIndex2index", Wire.class);
            root.setAccessible(true);
            LongArrayValues primary = (LongArrayValues) root.invoke(indexing, writerWire);
            assertEquals(2L, primary.getUsed());
            long writerOwnedSecondary1 = primary.getVolatileValueAt(1);
            assertTrue(writerOwnedSecondary1 > 0L);

            // Simulate the writer paused right before publishing primary[1] while records 8..15 are already committed.
            primary.setOrderedValueAt(1, 0L);
            long writePosWhilePaused = writer.store.writePosition();

            try (SingleChronicleQueue roQueue = SingleChronicleQueueBuilder.binary(directory.toFile())
                    .testBlockSize().indexCount(8).indexSpacing(1).readOnly(true).build()) {
                int cycle = queue.cycle();
                int readerThreads = 4;
                ExecutorService pool = Executors.newFixedThreadPool(readerThreads);
                CountDownLatch startGate = new CountDownLatch(1);
                List<Future<?>> futures = new ArrayList<>();
                for (int t = 0; t < readerThreads; t++) {
                    final boolean useReadOnlyQueue = (t % 2 == 0);
                    futures.add(pool.submit(() -> {
                        startGate.await();
                        SingleChronicleQueue targetQueue = useReadOnlyQueue ? roQueue : queue;
                        try (StoreTailer tailer = (StoreTailer) targetQueue.createTailer()) {
                            for (int round = 0; round < 40; round++) {
                                for (int seq = 8; seq < 16; seq++) {
                                    long idx = targetQueue.rollCycle().toIndex(cycle, seq);
                                    assertTrue(tailer.moveToIndex(idx), "Failed moveToIndex for seq=" + seq);
                                    assertEquals("paused-pub-" + seq, tailer.readText());
                                }
                                ExcerptTailer atEnd = tailer.toEnd();
                                assertNotNull(atEnd);
                            }
                        }
                        return null;
                    }));
                }
                startGate.countDown();
                for (Future<?> f : futures) {
                    f.get(20, TimeUnit.SECONDS);
                }
                pool.shutdownNow();

                // Verify zero reader allocation while paused: primary[1] is still 0 and writePosition did not move.
                assertEquals(0L, primary.getVolatileValueAt(1),
                        "Concurrent readers must never allocate or publish a missing secondary block");
                assertEquals(writePosWhilePaused, writer.store.writePosition(),
                        "Concurrent readers must not advance store writePosition");

                // Resume writer publication of its owned secondary block and append primary slot 2 (seq 16).
                primary.setOrderedValueAt(1, writerOwnedSecondary1);
                assertEquals(writerOwnedSecondary1, primary.getVolatileValueAt(1));
                writer.writeText("paused-pub-16");
                assertEquals(3L, primary.getUsed());
                assertTrue(primary.getVolatileValueAt(2) > writerOwnedSecondary1);

                try (ExcerptTailer verifier = roQueue.createTailer()) {
                    for (int i = 0; i <= 16; i++) {
                        assertEquals("paused-pub-" + i, verifier.readText());
                    }
                    assertNull(verifier.readText());
                }
            }
        }
    }

    private static long[] snapshot(LongArrayValues values) {
        long[] result = new long[(int) values.getUsed()];
        for (int i = 0; i < result.length; i++)
            result[i] = values.getVolatileValueAt(i);
        return result;
    }

    @Test
    void denseLookupIsLogarithmicAndHolesPreserveTheBestAnchor() throws Exception {
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(directory.toFile()).testBlockSize().build();
             StoreAppender writer = (StoreAppender) queue.createAppender()) {
            writer.writeText("initialize");
            Method search = SCQIndexing.class.getDeclaredMethod("findBestSecondarySlotForPosition",
                    LongArrayValues.class, int.class, long.class);
            search.setAccessible(true);
            long[] offsets = new long[256];
            for (int i = 0; i < offsets.length; i++)
                offsets[i] = 10L + i * 10;
            int[] reads = {0};
            LongArrayValues block = (LongArrayValues) Proxy.newProxyInstance(getClass().getClassLoader(),
                    new Class<?>[]{LongArrayValues.class}, (proxy, method, args) -> {
                        assertEquals("getVolatileValueAt", method.getName());
                        reads[0]++;
                        return offsets[((Number) args[0]).intValue()];
                    });
            for (int phase = 0; phase < 2; phase++) {
                if (phase == 1) {
                    offsets[0] = offsets[127] = offsets[254] = 0;
                }
                for (long target = 0; target <= 2570; target += 5) {
                    int best = -1;
                    for (int i = 0; i < offsets.length; i++)
                        if (offsets[i] > 0 && offsets[i] <= target)
                            best = i;
                    reads[0] = 0;
                    assertEquals(best, search.invoke(writer.store.indexing, block, offsets.length, target));
                    if (phase == 0)
                        assertTrue(reads[0] <= 9, "dense lookup exceeded binary-search bound");
                }
            }
        }
    }
}
