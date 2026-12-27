/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.bytes.Bytes;
import net.openhft.chronicle.core.Jvm;
import net.openhft.chronicle.core.time.SetTimeProvider;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.rollcycles.TestRollCycles;
import net.openhft.chronicle.wire.DocumentContext;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.nio.BufferOverflowException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;

public class CheckedEncoderArchiveTest extends QueueTestCommon {

    @Test
    public void checkedFailureDoesNotSurviveReopen() {
        File dir = getTmpDir();
        IOException expected = new IOException("encoding failed");
        try (ChronicleQueue q = ChronicleQueue.singleBuilder(dir).testBlockSize().build();
             ExcerptAppender a = q.createAppender()) {
            a.writeBytes(b -> b.writeLong(11));
            assertSame(expected, assertThrows(IOException.class, () -> a.writeBytes(b -> {
                b.writeLong(999);
                throw Jvm.rethrow(expected);
            })));
            a.writeBytes(b -> b.writeLong(22));
        }
        assertEquals(Arrays.asList(11L, 22L), readAllLongs(dir, null));
    }

    @Test
    public void checkedFailureOnFirstRecordInMiddleCycleDoesNotHideLaterRolls() {
        File dir = getTmpDir();
        SetTimeProvider time = new SetTimeProvider(0L);
        long cycleLen = TestRollCycles.TEST_DAILY.lengthInMillis();
        IOException expected = new IOException("middle-cycle checked failure");

        try (ChronicleQueue q = ChronicleQueue.singleBuilder(dir)
                .testBlockSize()
                .rollCycle(TestRollCycles.TEST_DAILY)
                .timeProvider(time)
                .build();
             ExcerptAppender a = q.createAppender()) {
            a.writeBytes(b -> b.writeLong(11));
            a.writeBytes(b -> b.writeLong(12));

            time.advanceMillis(cycleLen);
            assertSame(expected, assertThrows(IOException.class, () -> a.writeBytes(b -> {
                b.writeLong(999);
                throw Jvm.rethrow(expected);
            })));

            time.advanceMillis(cycleLen);
            a.writeBytes(b -> b.writeLong(22));
            assertEquals(Arrays.asList(11L, 12L, 22L), readLongsFromQueue(q));
        }
        assertEquals(Arrays.asList(11L, 12L, 22L), readAllLongs(dir, time));
    }

    @Test
    public void failedBytesStoreWriteInMiddleCycleDoesNotHideLaterRolls() {
        File dir = getTmpDir();
        SetTimeProvider time = new SetTimeProvider(0L);
        long cycleLen = TestRollCycles.TEST_DAILY.lengthInMillis();

        try (ChronicleQueue q = ChronicleQueue.singleBuilder(dir)
                .testBlockSize()
                .rollCycle(TestRollCycles.TEST_DAILY)
                .timeProvider(time)
                .build();
             ExcerptAppender a = q.createAppender()) {
            a.writeBytes(b -> b.writeLong(11));
            a.writeBytes(b -> b.writeLong(12));

            time.advanceMillis(cycleLen);
            Bytes<?> oversized = Bytes.allocateDirect(65537);
            try {
                oversized.writeSkip(65537);
                assertThrows(BufferOverflowException.class, () -> a.writeBytes(oversized));
            } finally {
                oversized.releaseLast();
            }

            time.advanceMillis(cycleLen);
            a.writeBytes(b -> b.writeLong(22));
            assertEquals(Arrays.asList(11L, 12L, 22L), readLongsFromQueue(q));
        }
        assertEquals(Arrays.asList(11L, 12L, 22L), readAllLongs(dir, time));
    }

    private static List<Long> readAllLongs(File dir, SetTimeProvider time) {
        SingleChronicleQueueBuilder builder = ChronicleQueue.singleBuilder(dir).testBlockSize();
        if (time != null) {
            builder.rollCycle(TestRollCycles.TEST_DAILY).timeProvider(time);
        }
        try (ChronicleQueue q = builder.build()) {
            return readLongsFromQueue(q);
        }
    }

    private static List<Long> readLongsFromQueue(ChronicleQueue q) {
        List<Long> values = new ArrayList<>();
        try (ExcerptTailer t = q.createTailer()) {
            for (; ; ) {
                try (DocumentContext dc = t.readingDocument()) {
                    if (!dc.isPresent())
                        break;
                    values.add(dc.wire().bytes().readLong());
                }
            }
        }
        return values;
    }
}
