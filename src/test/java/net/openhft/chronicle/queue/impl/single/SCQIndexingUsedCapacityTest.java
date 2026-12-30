/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.bytes.Bytes;
import net.openhft.chronicle.bytes.ref.BinaryLongArrayReference;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.RollCycle;
import net.openhft.chronicle.queue.rollcycles.TestRollCycles;
import net.openhft.chronicle.wire.DocumentContext;
import org.junit.Test;

import java.io.File;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.StandardOpenOption;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Checks that the persisted 'used' count of an index array is bounded by that array's capacity, not only by
 * {@link RollCycle#MAX_INDEX_COUNT}, so a corrupt count cannot make a query read past the array.
 */
public class SCQIndexingUsedCapacityTest extends QueueTestCommon {

    private static BinaryLongArrayReference arrayWithUsed(Bytes<?> bytes, int capacity, long used) {
        BinaryLongArrayReference.write(bytes, capacity);
        // the header is [capacity][used], followed by the values
        bytes.writeLong(8, used);
        BinaryLongArrayReference ref = new BinaryLongArrayReference();
        ref.bytesStore(bytes, 0, bytes.writePosition());
        return ref;
    }

    @Test
    public void usedUpToCapacityIsAccepted() {
        Bytes<?> bytes = Bytes.allocateElasticDirect();
        try {
            BinaryLongArrayReference ref = arrayWithUsed(bytes, 16, 16);
            assertEquals(16, ref.getCapacity());
            assertEquals(16, SCQIndexing.getUsedAsInt(ref));
            ref.close();
        } finally {
            bytes.releaseLast();
        }
    }

    @Test
    public void usedBeyondCapacityIsRejected() {
        Bytes<?> bytes = Bytes.allocateElasticDirect();
        try {
            // 100 is below MAX_INDEX_COUNT but above this array's capacity of 16
            BinaryLongArrayReference ref = arrayWithUsed(bytes, 16, 100);
            try {
                int used = SCQIndexing.getUsedAsInt(ref);
                fail("Expected IllegalStateException, got used=" + used);
            } catch (IllegalStateException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains("capacity"));
            } finally {
                ref.close();
            }
        } finally {
            bytes.releaseLast();
        }
    }

    @Test
    public void sequenceForPositionIgnoresCorruptUsedBeyondCapacity() throws Exception {
        final RollCycle rollCycle = TestRollCycles.TEST4_SECONDLY; // indexCount=32, indexSpacing=4
        final int capacity = rollCycle.defaultIndexCount();
        final int spacing = rollCycle.defaultIndexSpacing();
        final int count = 40;
        final File dir = getTmpDir();
        final long[] positions = new long[count];

        try (SingleChronicleQueue q = SingleChronicleQueueBuilder.binary(dir)
                .rollCycle(rollCycle).timeProvider(() -> 1_700_000_000_000L).build();
             ExcerptAppender appender = q.createAppender()) {
            long firstPos = -1;
            for (int i = 0; i < count; i++) {
                try (DocumentContext dc = appender.writingDocument()) {
                    long header = dc.wire().bytes().writePosition() - 4;
                    if (i == 0)
                        firstPos = header;
                    positions[i] = header;
                    // payload that looks like a valid excerpt position if read as an index entry
                    for (int j = 0; j < 64; j++)
                        dc.wire().bytes().writeLong(firstPos);
                }
            }
        }

        File[] files = dir.listFiles((d, n) -> n.endsWith(SingleChronicleQueue.SUFFIX));
        assertNotNull(files);
        assertEquals(1, files.length);
        final long expectedUsed = (count + spacing - 1) / spacing;
        final long corruptUsed = 500; // below MAX_INDEX_COUNT, well above the capacity of 32
        try (FileChannel fc = FileChannel.open(files[0].toPath(), StandardOpenOption.READ, StandardOpenOption.WRITE)) {
            // Read just the index prefix without keeping a mapping alive after the channel closes.
            ByteBuffer prefix = ByteBuffer.allocate(Math.toIntExact(positions[0])).order(ByteOrder.LITTLE_ENDIAN);
            while (prefix.hasRemaining())
                assertTrue("truncated index prefix", fc.read(prefix) > 0);
            int found = -1;
            for (int off = 0; off + 16 < positions[0]; off += 4) {
                if (prefix.getLong(off) == capacity && prefix.getLong(off + 8) == expectedUsed) {
                    found = off;
                    break;
                }
            }
            assertTrue("secondary index array not found", found >= 0);
            prefix.putLong(0, corruptUsed);
            prefix.clear();
            prefix.limit(Long.BYTES);
            fc.position(found + 8L);
            while (prefix.hasRemaining())
                fc.write(prefix);
            fc.force(false);
        }

        try (SingleChronicleQueue q = SingleChronicleQueueBuilder.binary(dir)
                .rollCycle(rollCycle).timeProvider(() -> 1_700_000_000_000L).build();
             ExcerptTailer tailer = q.createTailer();
             SingleChronicleQueueStore store = q.storeForCycle(q.firstCycle(), q.epoch(), false, null)) {
            assertNotNull(store);
            for (int k = 0; k < count; k++) {
                long seq = store.sequenceForPosition((StoreTailer) tailer, positions[k], true);
                assertEquals("sequence for excerpt " + k + " at position " + positions[k], k, seq);
            }
        }
    }
}
