/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.core.io.BackgroundResourceReleaser;
import net.openhft.chronicle.core.io.Closeable;
import net.openhft.chronicle.core.time.SetTimeProvider;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.rollcycles.SparseRollCycles;
import net.openhft.chronicle.wire.DocumentContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.StreamCorruptedException;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ResourceLock(Resources.SYSTEM_PROPERTIES)
class WrappedSequenceLookupTest extends QueueTestCommon {
    // HUGE_DAILY_XSPARSE stores 16 position bits in the sequence tracker.
    private static final int POSITION_PERIOD = 1 << 16;

    @TempDir
    Path directory;
    private SingleChronicleQueue queue;
    private StoreAppender appender;
    private StoreTailer tailer;
    private final String previousSetting = System.getProperty(RollCycleEncodeSequence.VERIFY_WRITE_POSITION);
    private final String previousEa = System.getProperty("chronicle.ea");

    @AfterEach
    void closeQueue() {
        try {
            Closeable.closeQuietly(tailer, appender, queue);
            // JUnit deletes the owned directory next; finish deferred unmapping first on Windows.
            BackgroundResourceReleaser.releasePendingResources();
        } finally {
            setVerification(previousSetting);
            setProperty("chronicle.ea", previousEa);
        }
    }

    private void setVerification(String value) {
        setProperty(RollCycleEncodeSequence.VERIFY_WRITE_POSITION, value);
    }

    private static void setProperty(String key, String value) {
        if (value == null)
            System.clearProperty(key);
        else
            System.setProperty(key, value);
    }

    private void leaveTrackerOnPreviousRecord(String setting) {
        setVerification(setting);
        queue = SingleChronicleQueueBuilder.builder()
                .path(directory.toFile())
                .rollCycle(SparseRollCycles.HUGE_DAILY_XSPARSE)
                .timeProvider(new SetTimeProvider())
                .testBlockSize()
                .build();
        appender = (StoreAppender) queue.createAppender();
        tailer = (StoreTailer) queue.createTailer();
        appender.writeText("first");
        appender.writeBytes(bytes -> bytes.writeSkip(POSITION_PERIOD - Integer.BYTES));
        long previous = appender.store.writePosition();
        appender.writeText("last");
        assertEquals(POSITION_PERIOD, appender.store.writePosition() - previous);

        // Reproduce a writer stopping after the full write position was published.
        appender.store.indexing.sequence.setSequence(1, previous);
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = "false")
    void disabledLookupUsesThePackedTracker(String setting) {
        System.clearProperty("chronicle.ea");
        leaveTrackerOnPreviousRecord(setting);
        assertEquals(appender.lastIndexAppended() - 1, queue.lastIndex());
    }

    @Test
    void earlyAccessKeepsVerificationOptInUntilTailAnchorsLand() {
        System.setProperty("chronicle.ea", "true");
        System.clearProperty(RollCycleEncodeSequence.VERIFY_WRITE_POSITION);
        assertFalse(RollCycleEncodeSequence.defaultVerifyWritePosition());
        leaveTrackerOnPreviousRecord(null);
        assertEquals(appender.lastIndexAppended() - 1, queue.lastIndex());
    }

    @Test
    void explicitTrueEnablesVerificationUnderEarlyAccess() {
        System.setProperty("chronicle.ea", "true");
        setVerification("true");
        assertTrue(RollCycleEncodeSequence.defaultVerifyWritePosition());
        leaveTrackerOnPreviousRecord("true");
        assertEquals(appender.lastIndexAppended(), queue.lastIndex());
    }

    @Test
    void explicitFalseRemainsDisabledUnderEarlyAccess() {
        System.setProperty("chronicle.ea", "true");
        leaveTrackerOnPreviousRecord("false");
        assertEquals(appender.lastIndexAppended() - 1, queue.lastIndex());
    }

    @Test
    void lastIndexIncludesTheLastCommittedRecord() {
        leaveTrackerOnPreviousRecord("true");
        assertEquals(appender.lastIndexAppended(), queue.lastIndex());
    }

    @Test
    void lastSequenceWithNoIndexWireStillFindsTheFinalRecord() throws StreamCorruptedException {
        leaveTrackerOnPreviousRecord("true");
        assertNull(tailer.wireForIndex());
        assertEquals(2, appender.store.lastSequenceNumber(tailer));
    }

    @Test
    void seekReadsTheRequestedRecord() {
        leaveTrackerOnPreviousRecord("true");
        assertTrue(tailer.moveToIndex(appender.lastIndexAppended() - 1));
        try (DocumentContext dc = tailer.readingDocument()) {
            assertTrue(dc.isPresent());
            assertEquals(POSITION_PERIOD - Integer.BYTES, dc.wire().bytes().readRemaining());
        }
    }

    @Test
    void forwardEndPointsPastTheLastCommittedRecord() {
        leaveTrackerOnPreviousRecord("true");
        assertEquals(appender.lastIndexAppended() + 1, tailer.toEnd().index());
    }

    @Test
    void positionLookupCountsTheFinalRecordOnce() throws StreamCorruptedException {
        leaveTrackerOnPreviousRecord("true");
        long position = appender.store.writePosition();
        assertEquals(2, appender.store.sequenceForPosition(appender, position, true));
        assertEquals(1, appender.store.sequenceForPosition(appender, position, false));
    }
}
