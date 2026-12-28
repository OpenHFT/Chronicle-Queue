/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.bytes.MappedBytes;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.RollCycles;
import net.openhft.chronicle.wire.DocumentContext;
import net.openhft.chronicle.wire.Wire;
import net.openhft.chronicle.wire.WireIn;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.IOException;
import java.util.*;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public final class MoveToIndexTest extends QueueTestCommon {
    @Rule
    public TemporaryFolder tmpFolder = new TemporaryFolder();

    @Test
    public void shouldMoveToPreviousIndexAfterDocumentIsConsumed() throws IOException {
        File queuePath = tmpFolder.newFolder("cq");

        try (ChronicleQueue queue = ChronicleQueue.singleBuilder(queuePath).build();
             ExcerptAppender appender = queue.createAppender()) {
            for (int i = 1; i < 10; ++i) {
                appender.writeText("id" + i);
            }

            ExcerptTailer tailer = queue.createTailer();
            assertNext(tailer, "id1");
            long index = tailer.index();
            assertNext(tailer, "id2");
            tailer.moveToIndex(index);
            assertNext(tailer, "id2");
            tailer.moveToIndex(index);
            assertNext(tailer, "id2");
        }
    }

    // https://github.com/OpenHFT/Chronicle-Queue/issues/401
    @Test
    public void testRandomMove() throws IOException {
        final Map<Long, String> messageByIndex = new HashMap<>();

        try (ChronicleQueue queue = SingleChronicleQueueBuilder.
                binary(tmpFolder.newFolder()).build();
             final ExcerptAppender appender = queue.createAppender()) {
            // create a queue and add some excerpts
            for (int i = 0; i < 10; i++) {
                final String message = "msg" + i;
                appender.writeDocument(w -> w.write("message").object(message));
                final long appendIndex = appender.lastIndexAppended();
                messageByIndex.put(appendIndex, message);
            }

            final Random random = new Random(1510298038000L);
            final List<Long> indices = new ArrayList<>(messageByIndex.keySet());
            final ExcerptTailer tailer = queue.createTailer();
            final AtomicReference<String> capturedMessage = new AtomicReference<>();
            for (int i = 0; i < 100; i++) {
                final long randomIndex = indices.get(random.nextInt(messageByIndex.keySet().size()));
                tailer.moveToIndex(randomIndex);
                tailer.readDocument(w -> capturedMessage.set((String) w.read("message").object()));
                assertEquals(messageByIndex.get(randomIndex), capturedMessage.get());
                tailer.readDocument(w -> w.read("message").object());
            }
        }
    }

    /**
     * Performs series of moveToIndex in order to bring tailer in NOT_REACHED_IN_CYCLE state
     * and check that it's correctly handled.
     * https://github.com/OpenHFT/Chronicle-Queue/issues/781
     *
     * @throws Exception If failed.
     */
    @Test
    public void testNotReachedInCycle() throws Exception {
        try (SingleChronicleQueue q = SingleChronicleQueueBuilder.binary(tmpFolder.newFolder()).build();
             ExcerptAppender appender = q.createAppender()) {
            ExcerptTailer tailer = q.createTailer();

            final int versionByte = 7;

            for (int i = 0; i < 5; i++) {
                try (DocumentContext dc = appender.writingDocument()) {
                    dc.wire().getValueOut().writeByte((byte) versionByte);
                    dc.wire().write("contentKey").text("contentValue");
                }
            }

            long index;
            try (DocumentContext dc = tailer.readingDocument()) {
                if (dc.wire().getValueIn().readByte() != versionByte)
                    throw new IllegalStateException("Illegal version bytes: " + dc.wire().bytes().readSkip(-1).toDebugString());

                index = dc.index();
            }

            int cycle = q.rollCycle().toCycle(index);
            long seq = q.rollCycle().toSequenceNumber(index);

            index = q.rollCycle().toIndex(cycle + 1, seq);
            assertFalse(tailer.moveToIndex(index));

            index = q.rollCycle().toIndex(cycle, seq + 6);
            assertFalse(tailer.moveToIndex(index));

            for (int i = 0; i < 5; i++) {
                try (DocumentContext dc = appender.writingDocument()) {
                    dc.wire().getValueOut().writeByte((byte) versionByte);
                    dc.wire().write("contentKey").text("contentValue");
                }
            }

            try (DocumentContext dc = tailer.readingDocument()) {
                if (dc.wire().getValueIn().readByte() != versionByte)
                    throw new IllegalStateException("Illegal version bytes: " + dc.wire().bytes().readSkip(-1).toDebugString());
            }
        }
    }

    @Test
    public void shouldWaitForRequestedIndexAfterEmptyRolledBackCycle() throws IOException {
        assertReadsIndexTenAfterEmptyRolledBackCycle(false);
    }

    @Test
    public void shouldWaitForRequestedIndexAfterEmptyRolledBackCycleWithEarlyRead() throws IOException {
        assertReadsIndexTenAfterEmptyRolledBackCycle(true);
    }

    private void assertReadsIndexTenAfterEmptyRolledBackCycle(boolean earlyRead) throws IOException {
        try (SingleChronicleQueue q = SingleChronicleQueueBuilder.binary(tmpFolder.newFolder())
                .rollCycle(RollCycles.FAST_HOURLY)
                .timeProvider(() -> 3_600_000L * 10)
                .build();
             ExcerptAppender appender = q.createAppender();
             ExcerptTailer tailer = q.createTailer()) {
            try (DocumentContext dc = appender.writingDocument()) {
                dc.wire().write().text("rolled-back");
                dc.rollbackOnClose();
            }

            long want = q.rollCycle().toIndex(10, 10);
            assertFalse(tailer.moveToIndex(want));
            if (earlyRead) {
                assertNull(tailer.readText());
            }

            for (int i = 0; i < 13; i++) {
                appender.writeText("m" + i);
            }

            assertNextWithSeq(q, tailer, 10, "m10");
            assertNextWithSeq(q, tailer, 11, "m11");
            assertNextWithSeq(q, tailer, 12, "m12");
            try (DocumentContext dc = tailer.readingDocument()) {
                assertFalse(dc.isPresent());
            }
        }
    }

    @Test
    public void shouldReachLaterCycleFromOlderEmptyUnclosedCycle() throws IOException {
        long[] nowMs = {3_600_000L * 11};
        try (SingleChronicleQueue q = SingleChronicleQueueBuilder.binary(tmpFolder.newFolder())
                .rollCycle(RollCycles.FAST_HOURLY)
                .timeProvider(() -> nowMs[0])
                .build();
             ExcerptAppender appender = q.createAppender()) {
            appender.writeText("later0");
            appender.writeText("later1");

            // Create cycle 10 directly after cycle 11 exists so cycle 10 stays empty and has no EOF marker.
            try (SingleChronicleQueueStore olderStore = q.storeForCycle(10, q.epoch(), true, null);
                 MappedBytes bytes = olderStore.bytes()) {
                Wire wire = q.wireType().apply(bytes);
                wire.usePadding(olderStore.dataVersion() > 0);
                bytes.readPositionUnlimited(0);
                WireIn.HeaderType headerType;
                while ((headerType = wire.readDataHeader(true)) == WireIn.HeaderType.META_DATA) {
                    int header = bytes.readVolatileInt();
                    bytes.readSkip(net.openhft.chronicle.wire.Wires.lengthOf(header));
                }
                assertEquals(WireIn.HeaderType.NONE, headerType);
            }
            q.refreshDirectoryListing();
            assertEquals(10, q.firstCycle());
            assertEquals(11, q.lastCycle());

            long expectedLaterIndex = q.rollCycle().toIndex(11, 0);
            try (ExcerptTailer tailer = q.createTailer()) {
                assertFalse(tailer.moveToIndex(q.rollCycle().toIndex(10, 10)));
                assertNextWithIndex(tailer, expectedLaterIndex, "later0");
            }
            try (ExcerptTailer tailer = q.createTailer()) {
                assertFalse(tailer.moveToIndex(q.rollCycle().toIndex(10, 0)));
                assertNextWithIndex(tailer, expectedLaterIndex, "later0");
            }
        }
    }

    @Test
    public void shouldAdvanceToLaterCycleAfterDelayedRollFromEmptyCycle() throws IOException {
        long[] nowMs = {3_600_000L * 10};
        try (SingleChronicleQueue q = SingleChronicleQueueBuilder.binary(tmpFolder.newFolder())
                .rollCycle(RollCycles.FAST_HOURLY)
                .timeProvider(() -> nowMs[0])
                .build();
             ExcerptAppender appender = q.createAppender();
             ExcerptTailer tailer = q.createTailer()) {
            try (DocumentContext dc = appender.writingDocument()) {
                dc.wire().write().text("rolled-back");
                dc.rollbackOnClose();
            }

            assertFalse(tailer.moveToIndex(q.rollCycle().toIndex(10, 10)));
            try (DocumentContext dc = tailer.readingDocument()) {
                assertFalse(dc.isPresent());
            }

            // Roll into cycle 11 with the same appender (which writes END_OF_DATA into empty cycle 10);
            // moveToIndexFromTheStart still returns NOT_REACHED because readDataHeader() returns false for EOF.
            nowMs[0] = 3_600_000L * 11;
            appender.writeText("later0");
            appender.writeText("later1");
            q.refreshDirectoryListing();
            assertEquals(10, q.firstCycle());
            assertEquals(11, q.lastCycle());

            // First read after the delayed roll transitions NOT_REACHED_IN_CYCLE -> END_OF_CYCLE.
            try (DocumentContext dc = tailer.readingDocument()) {
                assertFalse(dc.isPresent());
            }
            assertNextWithIndex(tailer, q.rollCycle().toIndex(11, 0), "later0");
            assertNextWithIndex(tailer, q.rollCycle().toIndex(11, 1), "later1");
        }
    }

    @Test
    public void shouldAdvanceToLaterCycleAfterUnclosedDelayedRollFromEmptyCycle() throws IOException {
        long[] nowMs = {3_600_000L * 10};
        try (SingleChronicleQueue q = SingleChronicleQueueBuilder.binary(tmpFolder.newFolder())
                .rollCycle(RollCycles.FAST_HOURLY)
                .timeProvider(() -> nowMs[0])
                .build();
             ExcerptAppender appender = q.createAppender();
             ExcerptTailer tailer = q.createTailer()) {
            try (DocumentContext dc = appender.writingDocument()) {
                dc.wire().write().text("rolled-back");
                dc.rollbackOnClose();
            }

            assertFalse(tailer.moveToIndex(q.rollCycle().toIndex(10, 10)));
            try (DocumentContext dc = tailer.readingDocument()) {
                assertFalse(dc.isPresent());
            }

            // Create cycle 11 directly and write via exact index so cycle 10 stays unclosed (no EOF marker).
            try (SingleChronicleQueueStore laterStore = q.storeForCycle(11, q.epoch(), true, null)) {
                org.junit.Assert.assertNotNull(laterStore);
            }
            writeExactText((InternalAppender) appender, q.rollCycle().toIndex(11, 0), "later0");
            q.refreshDirectoryListing();
            assertEquals(10, q.firstCycle());
            assertEquals(11, q.lastCycle());

            try (DocumentContext dc = tailer.readingDocument()) {
                assertFalse(dc.isPresent());
            }
            assertNextWithIndex(tailer, q.rollCycle().toIndex(11, 0), "later0");
        }
    }

    @Test
    public void shouldStayInNonEmptyOlderCycleWaitingForUnreachedSeqWhenLaterCycleExists() throws IOException {
        java.io.File dir = tmpFolder.newFolder();
        java.io.File cycle11Donor = tmpFolder.newFolder();
        try (SingleChronicleQueue donor = SingleChronicleQueueBuilder.binary(cycle11Donor)
                .rollCycle(RollCycles.FAST_HOURLY)
                .timeProvider(() -> 3_600_000L * 11)
                .build();
             ExcerptAppender donorAppender = donor.createAppender()) {
            donorAppender.writeText("later0");
        }
        java.io.File[] donorFiles = cycle11Donor.listFiles((d, n) -> n.endsWith(".cq4"));
        org.junit.Assert.assertNotNull(donorFiles);
        assertEquals(1, donorFiles.length);
        java.io.File donorCq4 = donorFiles[0];

        long[] nowMs = {3_600_000L * 10};
        try (SingleChronicleQueue q = SingleChronicleQueueBuilder.binary(dir)
                .rollCycle(RollCycles.FAST_HOURLY)
                .timeProvider(() -> nowMs[0])
                .build();
             ExcerptAppender appender = q.createAppender();
             ExcerptTailer tailer = q.createTailer();
             ExcerptTailer freshTailer = q.createTailer()) {
            appender.writeText("m0");
            appender.writeText("m1");

            // Seek to unreached seq 10 while cycle 10 is still the latest cycle.
            assertFalse(tailer.moveToIndex(q.rollCycle().toIndex(10, 10)));

            // Copy a real cycle 11 .cq4 into dir so cycle 10 remains genuinely unsealed (no EOF marker).
            java.nio.file.Files.copy(donorCq4.toPath(), new java.io.File(dir, donorCq4.getName()).toPath());
            q.refreshDirectoryListing();
            assertEquals(10, q.firstCycle());
            assertEquals(11, q.lastCycle());

            // Polling while seq 10 does not exist must stay in cycle 10 rather than jumping to cycle 11.
            for (int i = 0; i < 3; i++) {
                try (DocumentContext dc = tailer.readingDocument()) {
                    assertFalse("tailer must not jump to cycle 11 from non-empty cycle 10", dc.isPresent());
                }
            }

            // A fresh tailer calling moveToIndex on an already-older cycle restores to UNINITIALISED
            // (reads m0 in cycle 10, never jumps to later0 in cycle 11).
            assertFalse(freshTailer.moveToIndex(q.rollCycle().toIndex(10, 10)));
            assertNextWithIndex(freshTailer, q.rollCycle().toIndex(10, 0), "m0");

            // Append m2..m12 into cycle 10 using exact-index backfill.
            for (int i = 2; i < 13; i++) {
                writeExactText((InternalAppender) appender, q.rollCycle().toIndex(10, i), "m" + i);
            }
            assertNextWithIndex(tailer, q.rollCycle().toIndex(10, 10), "m10");
            assertNextWithIndex(tailer, q.rollCycle().toIndex(10, 11), "m11");
            assertNextWithIndex(tailer, q.rollCycle().toIndex(10, 12), "m12");
        }
    }

    private void writeExactText(InternalAppender appender, long index, String text) {
        net.openhft.chronicle.wire.Wire w = net.openhft.chronicle.wire.WireType.BINARY_LIGHT.apply(
                net.openhft.chronicle.bytes.Bytes.allocateElasticOnHeap());
        w.getValueOut().text(text);
        try {
            appender.writeBytes(index, w.bytes());
        } finally {
            w.bytes().releaseLast();
        }
    }

    @Test
    public void shouldPreserveNoFileAndExistingRecordsMoveToIndexBehavior() throws IOException {
        // No cycle file yet: moving to sequence 10 returns false and subsequent reads start at m0 (sequence 0).
        for (boolean earlyRead : new boolean[]{false, true}) {
            try (SingleChronicleQueue q = SingleChronicleQueueBuilder.binary(tmpFolder.newFolder())
                    .rollCycle(RollCycles.FAST_HOURLY)
                    .timeProvider(() -> 3_600_000L * 10)
                    .build();
                 ExcerptAppender appender = q.createAppender();
                 ExcerptTailer tailer = q.createTailer()) {
                assertFalse(tailer.moveToIndex(q.rollCycle().toIndex(10, 10)));
                if (earlyRead) {
                    assertNull(tailer.readText());
                }
                for (int i = 0; i < 13; i++) {
                    appender.writeText("m" + i);
                }
                assertNextWithSeq(q, tailer, 0, "m0");
            }
        }

        // Records already present: waiting for sequence 10 returns m10, and moving to an existing index returns true.
        for (int before : new int[]{1, 3, 9}) {
            for (boolean earlyRead : new boolean[]{false, true}) {
                try (SingleChronicleQueue q = SingleChronicleQueueBuilder.binary(tmpFolder.newFolder())
                        .rollCycle(RollCycles.FAST_HOURLY)
                        .timeProvider(() -> 3_600_000L * 10)
                        .build();
                     ExcerptAppender appender = q.createAppender();
                     ExcerptTailer tailer = q.createTailer()) {
                    for (int i = 0; i < before; i++) {
                        appender.writeText("m" + i);
                    }
                    assertFalse(tailer.moveToIndex(q.rollCycle().toIndex(10, 10)));
                    if (earlyRead) {
                        assertNull(tailer.readText());
                    }
                    for (int i = before; i < 13; i++) {
                        appender.writeText("m" + i);
                    }
                    assertNextWithSeq(q, tailer, 10, "m10");
                    assertTrue(tailer.moveToIndex(q.rollCycle().toIndex(10, 5)));
                    assertNextWithSeq(q, tailer, 5, "m5");
                }
            }
        }
    }

    @Test
    public void originalToEndOnEmptyRolledBackCycleDoesNotThrow() throws IOException {
        try (SingleChronicleQueue q = SingleChronicleQueueBuilder.binary(tmpFolder.newFolder())
                .rollCycle(RollCycles.FAST_HOURLY)
                .timeProvider(() -> 3_600_000L * 10)
                .build();
             ExcerptAppender appender = q.createAppender();
             ExcerptTailer tailer = q.createTailer()) {
            try (DocumentContext dc = appender.writingDocument()) {
                dc.wire().write().text("rolled-back");
                dc.rollbackOnClose();
            }

            ((StoreTailer) tailer).originalToEnd();
            appender.writeText("m0");
            assertNextWithSeq(q, tailer, 0, "m0");
        }
    }

    private void assertNextWithSeq(SingleChronicleQueue q, ExcerptTailer tailer, long expectedSeq, String expectedText) {
        try (DocumentContext dc = tailer.readingDocument()) {
            assertTrue("expected document at seq " + expectedSeq, dc.isPresent());
            assertEquals("sequence number", expectedSeq, q.rollCycle().toSequenceNumber(tailer.index()));
            assertEquals(expectedText, dc.wire().getValueIn().text());
        }
    }

    private void assertNextWithIndex(ExcerptTailer tailer, long expectedIndex, String expectedText) {
        try (DocumentContext dc = tailer.readingDocument()) {
            assertTrue("expected document at index " + Long.toHexString(expectedIndex), dc.isPresent());
            assertEquals("index", expectedIndex, tailer.index());
            assertEquals(expectedText, dc.wire().getValueIn().text());
        }
    }

    private void assertNext(ExcerptTailer tailer, String expected) {
        String next = tailer.readText();
        assertEquals(expected, next);
    }
}
