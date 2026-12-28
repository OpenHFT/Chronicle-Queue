/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.bytes.Bytes;
import net.openhft.chronicle.bytes.WriteBytesMarshallable;
import net.openhft.chronicle.core.io.ClosedIllegalStateException;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.TailerDirection;
import net.openhft.chronicle.wire.DocumentContext;
import org.junit.Test;

import java.io.File;

import static org.junit.Assert.*;

/**
 * Verifies closed-handle contracts for {@link StoreTailer} and {@link StoreAppender}:
 * mutating, read, write, seek, sync, and wire-access operations throw {@link ClosedIllegalStateException},
 * while passive inspection getters remain safe after close.
 */
public class ClosedHandleGuardsTest extends QueueTestCommon {

    @Test
    public void closedTailerRejectsReadSeekMutateAndAllowsPassiveGetters() {
        File dir = getTmpDir();
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(dir).build();
             ExcerptAppender appender = queue.createAppender()) {
            appender.writeText("first");
            long firstIndex = appender.lastIndexAppended();
            int cycle = appender.cycle();

            StoreTailer tailer = (StoreTailer) queue.createTailer();
            assertEquals("first", tailer.readText());
            long indexBeforeClose = tailer.index();
            int cycleBeforeClose = tailer.cycle();
            long lastReadBeforeClose = tailer.lastReadIndex();

            tailer.close();

            assertTrue(tailer.isClosed());
            assertEquals(indexBeforeClose, tailer.index());
            assertEquals(cycleBeforeClose, tailer.cycle());
            assertEquals(lastReadBeforeClose, tailer.lastReadIndex());
            assertEquals(TailerDirection.FORWARD, tailer.direction());
            assertEquals(queue.sourceId(), tailer.sourceId());
            assertEquals(queue.timeoutMS, tailer.timeoutMS());
            assertFalse(tailer.striding());
            assertFalse(tailer.readAfterReplicaAcknowledged());
            assertSame(queue, tailer.queue());
            assertNotNull(tailer.state());
            assertNull(tailer.currentFile());
            assertNotNull(tailer.toString());

            assertThrows(ClosedIllegalStateException.class, () -> tailer.moveToIndex(firstIndex));
            assertThrows(ClosedIllegalStateException.class, () -> tailer.moveToCycle(cycle));
            assertThrows(ClosedIllegalStateException.class, tailer::toStart);
            assertThrows(ClosedIllegalStateException.class, tailer::toEnd);
            assertThrows(ClosedIllegalStateException.class, tailer::originalToEnd);
            assertThrows(ClosedIllegalStateException.class, () -> tailer.setCycle(cycle));
            assertThrows(ClosedIllegalStateException.class, tailer::readingDocument);
            assertThrows(ClosedIllegalStateException.class, () -> tailer.readingDocument(false));
            assertThrows(ClosedIllegalStateException.class, () -> tailer.readingDocument(true));
            assertThrows(ClosedIllegalStateException.class, tailer::readText);
            assertThrows(ClosedIllegalStateException.class, () -> tailer.readDocument(w -> {
            }));
            assertThrows(ClosedIllegalStateException.class, () -> tailer.direction(TailerDirection.BACKWARD));
            assertThrows(ClosedIllegalStateException.class, () -> tailer.striding(true));
            assertThrows(ClosedIllegalStateException.class, () -> tailer.readAfterReplicaAcknowledged(true));
            assertThrows(ClosedIllegalStateException.class, tailer::sync);
            assertThrows(ClosedIllegalStateException.class, tailer::wire);
            assertThrows(ClosedIllegalStateException.class, tailer::wireForIndex);
            assertThrows(ClosedIllegalStateException.class, () -> tailer.excerptsInCycle(cycle));
        }
    }

    @Test
    public void closedTailerWithDirectionNoneRejectsReadingDocument() {
        File dir = getTmpDir();
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(dir).build();
             ExcerptAppender appender = queue.createAppender()) {
            appender.writeText("msg");

            ExcerptTailer tailer = queue.createTailer().direction(TailerDirection.NONE);
            tailer.close();

            assertTrue(tailer.isClosed());
            assertEquals(TailerDirection.NONE, tailer.direction());
            assertThrows(ClosedIllegalStateException.class, tailer::readingDocument);
            assertThrows(ClosedIllegalStateException.class, tailer::toStart);
            assertThrows(ClosedIllegalStateException.class, tailer::sync);
        }
    }

    @Test
    public void closedNamedTailerRetainsPassiveIndexAndCycleAfterTailerAndQueueClose() {
        File dir = getTmpDir();
        StoreTailer namedTailer;
        long expectedIndex;
        int expectedCycle;
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(dir).build();
             ExcerptAppender appender = queue.createAppender()) {
            appender.writeText("one");
            appender.writeText("two");

            namedTailer = (StoreTailer) queue.createTailer("named-reader");
            assertEquals("one", namedTailer.readText());
            expectedIndex = namedTailer.index();
            expectedCycle = namedTailer.cycle();

            namedTailer.close();

            assertTrue(namedTailer.isClosed());
            assertEquals(expectedIndex, namedTailer.index());
            assertEquals(expectedCycle, namedTailer.cycle());
            assertNotNull(namedTailer.toString());
            assertThrows(ClosedIllegalStateException.class, namedTailer::toStart);
            assertThrows(ClosedIllegalStateException.class, namedTailer::readingDocument);
            assertThrows(ClosedIllegalStateException.class, namedTailer::sync);
        }

        // Also remains safe after the parent queue itself is closed
        assertTrue(namedTailer.isClosed());
        assertEquals(expectedIndex, namedTailer.index());
        assertEquals(expectedCycle, namedTailer.cycle());
        assertNotNull(namedTailer.toString());
    }

    @Test
    public void closedAppenderRejectsWriteControlAndAllowsPassiveGetters() {
        File dir = getTmpDir();
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(dir).build()) {
            StoreAppender appender = (StoreAppender) queue.createAppender();
            appender.writeText("payload");
            long writtenIndex = appender.lastIndexAppended();
            int writtenCycle = appender.cycle();

            appender.close();

            assertTrue(appender.isClosed());
            assertEquals(writtenIndex, appender.lastIndexAppended());
            assertEquals(writtenCycle, appender.cycle());
            assertEquals(queue.sourceId(), appender.sourceId());
            assertEquals(queue.timeoutMS, appender.timeoutMS());
            assertSame(queue, appender.queue());
            assertNull(appender.currentFile());
            assertTrue(appender.writingIsComplete());
            assertNotNull(appender.toString());

            assertThrows(ClosedIllegalStateException.class, appender::writingDocument);
            assertThrows(ClosedIllegalStateException.class, () -> appender.writingDocument(true));
            assertThrows(ClosedIllegalStateException.class, () -> appender.acquireWritingDocument(false));
            assertThrows(ClosedIllegalStateException.class, () -> appender.writeText("after-close"));
            assertThrows(ClosedIllegalStateException.class, () -> appender.writeBytes(Bytes.from("raw")));
            assertThrows(ClosedIllegalStateException.class, () -> appender.writeBytes(writtenIndex + 1, Bytes.from("raw")));
            assertThrows(ClosedIllegalStateException.class, () -> appender.writeBytes((WriteBytesMarshallable) b -> b.writeByte((byte) 1)));
            assertThrows(ClosedIllegalStateException.class, appender::pretouch);
            assertThrows(ClosedIllegalStateException.class, appender::microTouch);
            assertThrows(ClosedIllegalStateException.class, appender::bgMicroTouch);
            assertThrows(ClosedIllegalStateException.class, appender::normaliseEOFs);
            assertThrows(ClosedIllegalStateException.class, appender::sync);
            assertThrows(ClosedIllegalStateException.class, appender::wire);
            assertThrows(ClosedIllegalStateException.class, appender::wireForIndex);
        }
    }

    @Test
    public void closedUnusedAppenderPassiveCycleSafeAfterQueueCloseAndLastIndexStillReportsUnwritten() {
        File dir = getTmpDir();
        StoreAppender appender;
        int expectedCycle;
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(dir).build()) {
            expectedCycle = queue.cycle();
            appender = (StoreAppender) queue.createAppender();
        }

        assertTrue(appender.isClosed());
        assertEquals(expectedCycle, appender.cycle());
        assertThrows(ClosedIllegalStateException.class, appender::normaliseEOFs);
        assertThrows(ClosedIllegalStateException.class, appender::sync);
        assertThrows(ClosedIllegalStateException.class, appender::wire);
        assertThrows(ClosedIllegalStateException.class, appender::wireForIndex);

        IllegalStateException noAppend = assertThrows(IllegalStateException.class, appender::lastIndexAppended);
        assertFalse("Unwritten appender should report missing append rather than CISE",
                noAppend instanceof ClosedIllegalStateException);
    }

    @Test
    public void openHandleFastPathRemainsFunctional() {
        File dir = getTmpDir();
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(dir).build();
             ExcerptAppender appender = queue.createAppender();
             ExcerptTailer tailer = queue.createTailer()) {
            try (DocumentContext empty = tailer.readingDocument()) {
                assertFalse(empty.isPresent());
            }
            appender.writeText("hello");
            assertEquals("hello", tailer.readText());
            try (DocumentContext emptyAfter = tailer.readingDocument()) {
                assertFalse(emptyAfter.isPresent());
            }
        }
    }
}
