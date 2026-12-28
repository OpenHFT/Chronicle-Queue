/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.bytes.Bytes;
import net.openhft.chronicle.bytes.BytesUtil;
import net.openhft.chronicle.core.io.BackgroundResourceReleaser;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.wire.DocumentContext;
import net.openhft.chronicle.wire.Wires;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicLong;

import static java.nio.file.StandardCopyOption.REPLACE_EXISTING;
import static net.openhft.chronicle.queue.rollcycles.TestRollCycles.TEST_DAILY;
import static org.junit.jupiter.api.Assertions.*;

class ClockRollbackDeliveryTest {
    private static final long DAY = TEST_DAILY.lengthInMillis();

    @TempDir
    Path directory;
    final AtomicLong time = new AtomicLong(10 * DAY);

    enum RollAtRegressedTime { SEALED, MISSING, UNSEALED }

    @ParameterizedTest
    @EnumSource(RollAtRegressedTime.class)
    void ordinaryWritesKeepTheirIndexesAndDeliveryOrder(RollAtRegressedTime earlier) throws IOException {
        long[] indexes = new long[5];
        Path saved = directory.resolve("first-roll.snapshot");
        Path oldest;
        long nextHeader;
        try (SingleChronicleQueue queue = open(); ExcerptAppender writer = queue.createAppender()) {
            indexes[0] = write(writer, 11, false);
            StoreAppender appender = (StoreAppender) writer;
            long header = appender.store.writePosition();
            long end = header + 4 + Wires.lengthOf(appender.wire().bytes().readInt(header));
            nextHeader = end + BytesUtil.padOffset(end);
            oldest = writer.currentFile().toPath();
            if (earlier == RollAtRegressedTime.UNSEALED) {
                Files.copy(oldest, saved);
                assertEquals(Wires.NOT_INITIALIZED, headerAt(saved, nextHeader));
            }
            time.set(16 * DAY);
            indexes[1] = write(writer, 22, true);
        }
        BackgroundResourceReleaser.releasePendingResources();
        assertEquals(Wires.END_OF_DATA, headerAt(oldest, nextHeader));
        if (earlier == RollAtRegressedTime.UNSEALED)
            Files.copy(saved, oldest, REPLACE_EXISTING);

        try (SingleChronicleQueue queue = open(); ExcerptTailer live = queue.createTailer();
             ExcerptAppender writer = queue.createAppender()) {
            assertTrue(live.moveToIndex(indexes[1]));
            assertNext(live, indexes[1], 22);
            if (earlier == RollAtRegressedTime.UNSEALED)
                assertEquals(Wires.NOT_INITIALIZED, headerAt(oldest, nextHeader));
            time.set((earlier == RollAtRegressedTime.MISSING ? 12 : 10) * DAY);
            indexes[2] = write(writer, 33, false);
            indexes[3] = write(writer, 44, true);
            assertEquals(16, TEST_DAILY.toCycle(indexes[2]));
            assertEquals(indexes[2] + 1, indexes[3]);
            assertNext(live, indexes[2], 33);
            assertNext(live, indexes[3], 44);
            time.set(17 * DAY);
            indexes[4] = write(writer, 55, false);
            assertNext(live, indexes[4], 55);
            assertExhausted(live);
        }

        try (SingleChronicleQueue reopened = open(); ExcerptTailer fresh = reopened.createTailer()) {
            for (int i = 0; i < indexes.length; ++i) {
                if (i != 0)
                    assertTrue(indexes[i - 1] < indexes[i]);
                awaitNext(fresh, indexes[i], 11L * (i + 1), earlier);
            }
            assertExhausted(fresh);
        }
    }

    @Test
    void explicitReplayUsesRequestedCycleAndLeavesDuplicateUnchanged() {
        time.set(16 * DAY);
        long first = TEST_DAILY.toIndex(10, 0);
        try (SingleChronicleQueue queue = open(); ExcerptAppender writer = queue.createAppender()) {
            InternalAppender replay = (InternalAppender) writer;
            Bytes<?> value = Bytes.allocateElasticOnHeap(8);
            try {
                value.writeLong(11);
                replay.writeBytes(first, value);
                value.clear().writeLong(99);
                replay.writeBytes(first, value);
                assertThrows(IllegalIndexException.class, () -> replay.writeBytes(first + 2, value));
                value.clear().writeLong(22);
                replay.writeBytes(first + 1, value);
            } finally {
                value.releaseLast();
            }
        }
        try (SingleChronicleQueue reopened = open(); ExcerptTailer fresh = reopened.createTailer()) {
            assertNext(fresh, first, 11);
            assertNext(fresh, first + 1, 22);
            assertExhausted(fresh);
        }
    }

    private SingleChronicleQueue open() {
        return SingleChronicleQueueBuilder.binary(directory.toFile())
                .timeProvider(time::get).rollCycle(TEST_DAILY).testBlockSize().build();
    }

    private static long write(ExcerptAppender writer, long value, boolean raw) {
        if (raw) {
            Bytes<?> bytes = Bytes.allocateElasticOnHeap(8);
            try {
                bytes.writeLong(value);
                writer.writeBytes(bytes);
            } finally {
                bytes.releaseLast();
            }
        } else {
            try (DocumentContext dc = writer.writingDocument()) {
                dc.wire().bytes().writeLong(value);
            }
        }
        return writer.lastIndexAppended();
    }

    private static int headerAt(Path file, long position) throws IOException {
        byte[] bytes = new byte[4];
        try (RandomAccessFile input = new RandomAccessFile(file.toFile(), "r")) {
            input.seek(position);
            input.readFully(bytes);
        }
        return ByteBuffer.wrap(bytes).order(ByteOrder.nativeOrder()).getInt();
    }

    private static void assertNext(ExcerptTailer reader, long index, long value) {
        try (DocumentContext dc = reader.readingDocument()) {
            assertTrue(dc.isPresent(), "missing record " + value);
            assertEquals(index, dc.index());
            assertEquals(value, dc.wire().bytes().readLong());
        }
    }

    private static void awaitNext(ExcerptTailer reader, long index, long value, RollAtRegressedTime earlier) {
        for (int poll = 0; poll < 100; poll++) {
            try (DocumentContext dc = reader.readingDocument()) {
                if (dc.isPresent()) {
                    assertEquals(index, dc.index());
                    assertEquals(value, dc.wire().bytes().readLong());
                    return;
                }
            }
            java.util.concurrent.locks.LockSupport.parkNanos(1_000_000L);
        }
        fail("reopen missed " + value + " after 100 polls with " + earlier + " roll");
    }

    private static void assertExhausted(ExcerptTailer reader) {
        try (DocumentContext dc = reader.readingDocument()) {
            assertFalse(dc.isPresent(), "unexpected additional record");
        }
    }
}
