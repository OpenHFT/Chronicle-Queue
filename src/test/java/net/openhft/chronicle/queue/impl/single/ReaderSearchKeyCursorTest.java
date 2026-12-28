/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.bytes.Bytes;
import net.openhft.chronicle.core.time.SetTimeProvider;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.reader.ChronicleReader;
import net.openhft.chronicle.queue.reader.Reader;
import net.openhft.chronicle.queue.reader.comparator.BinarySearchComparator;
import net.openhft.chronicle.wire.BinaryWire;
import net.openhft.chronicle.wire.Wire;
import org.junit.After;
import org.junit.Test;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static net.openhft.chronicle.queue.rollcycles.TestRollCycles.TEST_SECONDLY;
import static org.junit.Assert.*;

public class ReaderSearchKeyCursorTest extends QueueTestCommon {

    private static Wire activeKey;
    private static RuntimeException failureToThrow;
    private static boolean throwOnScan;
    private static int compareCalls;

    @After
    public void clearComparatorState() {
        activeKey = null;
        failureToThrow = null;
        throwOnScan = false;
        compareCalls = 0;
    }

    public static final class ConsumingKeyComparator implements BinarySearchComparator {
        @Override
        public void accept(Reader reader) {
            // The test supplies its search key before invoking ChronicleReader.execute().
        }

        @Override
        public Wire wireKey() {
            return activeKey;
        }

        @Override
        public int compare(Wire entry, Wire key) {
            compareCalls++;
            int result = Integer.compare(entry.read("key").int32(), key.read("key").int32());
            // Fail on a scan call after BinarySearch.search() has returned the adjacent entry.
            if (failureToThrow != null && (!throwOnScan || compareCalls > 2))
                throw failureToThrow;
            return result;
        }
    }

    @Test
    public void duplicateSearchStartsAtFirstMatchInBothDirections() {
        assertReaderSelection(new int[]{1, 4, 4, 4, 7}, false, Arrays.asList("id: 1", "id: 2", "id: 3", "id: 4"));
        assertReaderSelection(new int[]{1, 4, 4, 4, 7}, true, Arrays.asList("id: 3", "id: 2", "id: 1", "id: 0"));
    }

    @Test
    public void followingEntryScanStartsAtAdjacentMatchInBothDirections() {
        assertReaderSelection(new int[]{1, 3, 5}, false, Arrays.asList("id: 2"));
        assertReaderSelection(new int[]{1, 3, 5}, true, Arrays.asList("id: 1", "id: 0"));
    }

    @Test
    public void failedComparisonRestoresKeyCursor() {
        Bytes<?> bytes = Bytes.allocateElasticOnHeap();
        try {
            File dir = writeEntries(new int[]{1, 3, 5});
            activeKey = new BinaryWire(bytes);
            activeKey.write("key").int32(4);
            long position = bytes.readPosition();
            failureToThrow = new IllegalStateException("comparison failed");
            throwOnScan = true;

            ChronicleReader reader = new ChronicleReader()
                    .withBasePath(dir.toPath())
                    .withBinarySearch(ConsumingKeyComparator.class.getName())
                    .withMessageSink(ignored -> { });
            assertSame(failureToThrow, assertThrows(IllegalStateException.class, reader::execute));
            assertEquals(position, bytes.readPosition());
        } finally {
            bytes.releaseLast();
        }
    }

    @Test
    public void crossCycleSearchRestoresConsumingComparatorKey() {
        Bytes<?> bytes = Bytes.allocateElasticOnHeap();
        Wire key = new BinaryWire(bytes);
        key.write("key").int32(2);
        SetTimeProvider time = new SetTimeProvider();
        time.currentTimeMillis(100_000);
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(getTmpDir())
                .testBlockSize().rollCycle(TEST_SECONDLY).timeProvider(time).build();
             ExcerptAppender appender = queue.createAppender();
             ExcerptTailer tailer = queue.createTailer()) {
            appender.writeDocument(w -> w.write("key").int32(1));
            time.advanceMillis(2_000);
            appender.writeDocument(w -> w.write("key").int32(2));
            long expected = appender.lastIndexAppended();
            long position = bytes.readPosition();
            assertEquals(expected, BinarySearch.search(tailer, key, new ConsumingKeyComparator()));
            assertEquals(position, bytes.readPosition());
        } finally {
            bytes.releaseLast();
        }
    }

    private void assertReaderSelection(int[] keys, boolean backwards, List<String> expectedIds) {
        Bytes<?> bytes = Bytes.allocateElasticOnHeap();
        try {
            File dir = writeEntries(keys);
            activeKey = new BinaryWire(bytes);
            activeKey.write("key").int32(4);
            long position = bytes.readPosition();
            compareCalls = 0;

            List<String> output = new ArrayList<>();
            ChronicleReader reader = new ChronicleReader()
                    .withBasePath(dir.toPath())
                    .withBinarySearch(ConsumingKeyComparator.class.getName())
                    .withMessageSink(output::add);
            if (backwards)
                reader.inReverseOrder();
            reader.execute();

            assertEquals(position, bytes.readPosition());
            List<String> actualIds = new ArrayList<>();
            for (String line : output) {
                for (String expectedId : expectedIds) {
                    if (line.contains(expectedId))
                        actualIds.add(expectedId);
                }
                // Detect unexpected entries emitted before/after the expected range.
                if (line.contains("id: ") && expectedIds.stream().noneMatch(line::contains))
                    fail("Unexpected entry in reader output: " + line);
            }
            assertEquals(expectedIds, actualIds);
        } finally {
            bytes.releaseLast();
        }
    }

    private File writeEntries(int[] keys) {
        File dir = getTmpDir();
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(dir)
                .testBlockSize().rollCycle(TEST_SECONDLY).build();
             ExcerptAppender appender = queue.createAppender()) {
            for (int i = 0; i < keys.length; i++) {
                int key = keys[i];
                int id = i;
                appender.writeDocument(w -> {
                    w.write("key").int32(key);
                    w.write("id").int32(id);
                });
            }
        }
        return dir;
    }
}
