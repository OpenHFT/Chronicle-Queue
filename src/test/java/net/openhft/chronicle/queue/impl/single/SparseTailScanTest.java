/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.core.io.BackgroundResourceReleaser;
import net.openhft.chronicle.core.io.Closeable;
import net.openhft.chronicle.core.time.SetTimeProvider;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.impl.ExcerptContext;
import net.openhft.chronicle.queue.rollcycles.SparseRollCycles;
import net.openhft.chronicle.wire.BinaryWire;
import net.openhft.chronicle.wire.Wire;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.StreamCorruptedException;
import java.nio.file.Path;

import static net.openhft.chronicle.wire.Sequence.NOT_FOUND;
import static org.easymock.EasyMock.createMock;
import static org.easymock.EasyMock.expect;
import static org.easymock.EasyMock.replay;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ResourceLock(Resources.SYSTEM_PROPERTIES)
class SparseTailScanTest extends QueueTestCommon {
    @TempDir
    Path directory;
    private SingleChronicleQueue queue;
    private StoreAppender appender;
    private final String previousVerification = System.getProperty(RollCycleEncodeSequence.VERIFY_WRITE_POSITION);
    private final String previousLookup = System.getProperty(RollCycleEncodeSequence.SPARSE_TAIL_LOOKUP);

    @AfterEach
    void closeQueue() {
        try {
            Closeable.closeQuietly(appender, queue);
            // Complete deferred unmapping before JUnit deletes the owned temporary directory.
            BackgroundResourceReleaser.releasePendingResources();
        } finally {
            setProperty(RollCycleEncodeSequence.VERIFY_WRITE_POSITION, previousVerification);
            setProperty(RollCycleEncodeSequence.SPARSE_TAIL_LOOKUP, previousLookup);
        }
    }

    private static void setProperty(String key, String value) {
        if (value == null)
            System.clearProperty(key);
        else
            System.setProperty(key, value);
    }

    private void openQueue(String verify, String lookup) {
        setProperty(RollCycleEncodeSequence.VERIFY_WRITE_POSITION, verify);
        setProperty(RollCycleEncodeSequence.SPARSE_TAIL_LOOKUP, lookup);
        queue = SingleChronicleQueueBuilder.builder().path(directory.toFile())
                .timeProvider(new SetTimeProvider()).rollCycle(SparseRollCycles.HUGE_DAILY_XSPARSE)
                .testBlockSize().build();
        appender = (StoreAppender) queue.createAppender();
    }

    @ParameterizedTest
    @CsvSource({",,false", "false,indexed,false", "true,,false", "true,unknown,false", "true,indexed,true", "true,writer,true", "true,reader,true"})
    void sparseTailScanUsesTheIndexOnlyWhenSelected(String verify, String lookup, boolean indexed) throws StreamCorruptedException {
        openQueue(verify, lookup);
        for (int i = 0; i < 63; i++)
            appender.writeText("data");
        long published = appender.store.writePosition();
        // The roll's first index pages already take more than one tracker period.
        assertTrue(published > 1 << 16);
        appender.writeText("committed suffix");
        SCQIndexing indexing = appender.store.indexing;
        indexing.writePosition.setValue(published);
        indexing.sequence.setSequence(62, published);

        assertTailLookup(63, 3, indexed, Boolean.parseBoolean(verify));
    }

    @ParameterizedTest
    @CsvSource({"true,,false", "false,writer,false", "true,indexed,false", "true,writer,true", "true,reader,true"})
    void longSparseScanUsesLocalWritesInWriterAndReaderModes(String verify, String lookup, boolean writer) throws StreamCorruptedException {
        openQueue(verify, lookup);
        appender.writeBytes(bytes -> bytes.writeSkip(1 << 16));
        for (int i = 1; i < 256; i++)
            appender.writeText("data");
        assertTailLookup(255, 2, writer, Boolean.parseBoolean(verify));
    }

    @ParameterizedTest
    @CsvSource({",reader", "false,reader", "true,", "true,unknown", "true,indexed", "true,writer", "true,reader"})
    void reacquiredStoresShareProgressOnlyInReaderMode(String verify, String lookup) throws StreamCorruptedException {
        openQueue(verify, lookup);
        boolean verified = Boolean.parseBoolean(verify);
        boolean shared = verified && "reader".equals(lookup);
        appender.writeBytes(bytes -> bytes.writeSkip(1 << 16));
        appender.writeText("last");
        long position = appender.store.writePosition();
        try (SingleChronicleQueue reader = SingleChronicleQueueBuilder.binary(queue.file())
                .testBlockSize().rollCycle(queue.rollCycle()).timeProvider(new SetTimeProvider()).build();
             SingleChronicleQueueStore cold = reader.storeForCycle(0, 0, false, null)) {
            assertEquals(verified ? NOT_FOUND : 1, cold.indexing.sequence.getSequenceAt(position));

            try (StoreTailer readerTailer = (StoreTailer) reader.createTailer()) {
                assertEquals(2, readerTailer.excerptsInCycle(0));
                appender.writeText("next");
                position = appender.store.writePosition();
                assertEquals(3, readerTailer.excerptsInCycle(0));
            }

            try (SingleChronicleQueueStore reacquired = reader.storeForCycle(0, 0, false, null)) {
                assertNotSame(cold, reacquired);
                assertEquals(!verified || shared ? 2 : NOT_FOUND, reacquired.indexing.sequence.getSequenceAt(position));
            }
        }
    }

    private void assertTailLookup(long sequence, int shortScan, boolean optimised, boolean verified) throws StreamCorruptedException {
        class CountingWire extends BinaryWire {
            int headers;

            CountingWire() {
                super(appender.wireForIndex().bytes());
            }

            @Override
            public HeaderType readDataHeader(boolean includeMetaData) {
                headers++;
                return super.readDataHeader(includeMetaData);
            }
        }
        CountingWire counter = new CountingWire();
        Wire wire = counter;
        wire.usePadding(appender.wireForIndex().usePadding());
        ExcerptContext reader = createMock(ExcerptContext.class);
        expect(reader.wireForIndex()).andStubReturn(wire);
        replay(reader);
        assertEquals(sequence, appender.store.sequenceForPosition(reader, Long.MAX_VALUE, true));
        if (optimised)
            assertEquals(shortScan, counter.headers);
        else
            assertTrue(counter.headers > shortScan);

        counter.headers = 0;
        assertEquals(sequence, appender.store.lastSequenceNumber(reader));
        if (optimised)
            assertEquals(shortScan, counter.headers);
        else if (verified)
            assertTrue(counter.headers > shortScan);
    }
}
