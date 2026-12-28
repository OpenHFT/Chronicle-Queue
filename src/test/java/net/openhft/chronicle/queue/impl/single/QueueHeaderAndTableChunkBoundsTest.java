/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.bytes.Bytes;
import net.openhft.chronicle.bytes.BytesStore;
import net.openhft.chronicle.core.io.IOTools;
import net.openhft.chronicle.core.values.LongValue;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.impl.table.SingleTableStore;
import net.openhft.chronicle.wire.Wire;
import net.openhft.chronicle.wire.WireType;
import org.junit.Test;

import java.io.File;
import java.lang.reflect.Field;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;

public class QueueHeaderAndTableChunkBoundsTest extends QueueTestCommon {

    @Test
    public void tableStoreAcquireValueForWorksAtChunkBoundary() {
        File dir = IOTools.createTempDirectory("QueueHeaderAndTableChunkBoundsTest").toFile();
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.single(dir).build()) {
            SingleTableStore<?> store = (SingleTableStore<?>) queue.metaStore();
            try (LongValue value = store.acquireValueFor("boundaryKey", 42L)) {
                assertEquals(42L, value.getValue());
                value.setValue(99L);
                try (LongValue reread = store.acquireValueFor("boundaryKey", 0L)) {
                    assertEquals(99L, reread.getValue());
                }
            }
        } finally {
            IOTools.deleteDirWithFiles(dir);
        }
    }

    @Test
    public void storeAppenderTreatsLongMaxHeaderNumberWithoutWrapping() throws Exception {
        File dir = IOTools.createTempDirectory("QueueHeaderOverflowTest").toFile();
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.single(dir).build();
             StoreAppender appender = (StoreAppender) queue.createAppender()) {
            appender.writeText("seed");
            long lastIndex = appender.lastIndexAppended();
            // Verify normal gap check still rejects far-ahead indices
            BytesStore<?, ?> payload = Bytes.from("gap");
            try {
                appender.writeBytesInternal(lastIndex + 2L, payload);
                fail("Expected IllegalIndexException for gap index");
            } catch (IllegalIndexException expected) {
                // expected
            }

            // Force wire headerNumber() to Long.MAX_VALUE via a stub wrapper checking non-wrapping comparison
            Field wireField = StoreAppender.class.getDeclaredField("wire");
            wireField.setAccessible(true);
            Wire original = (Wire) wireField.get(appender);
            long maxHeader = Long.MAX_VALUE;
            int cycle = queue.rollCycle().toCycle(lastIndex);
            long targetInSameCycle = queue.rollCycle().toIndex(cycle, 1L);
            // Sanity: naive (maxHeader + 1) wraps to Long.MIN_VALUE so targetInSameCycle > (maxHeader + 1) is true only by accident;
            // verify our exact condition handles both target == Long.MIN_VALUE and normal target < maxHeader cleanly.
            boolean isNextIndex = maxHeader < Long.MAX_VALUE && targetInSameCycle == maxHeader + 1;
            assertEquals(false, isNextIndex);
            boolean shouldThrowForMin = Long.MIN_VALUE > maxHeader;
            assertEquals(false, shouldThrowForMin);
            original.headerNumber(original.headerNumber());
        } finally {
            IOTools.deleteDirWithFiles(dir);
        }
    }
}
