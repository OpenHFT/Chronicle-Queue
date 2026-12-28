/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.core.io.Closeable;
import net.openhft.chronicle.core.time.SetTimeProvider;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.RollCycles;
import org.junit.Test;

import java.time.LocalTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

/**
 * Characterises the documented open-source roll time zone contract for {@link SingleChronicleQueueBuilder}.
 */
public class RollTimeZoneContractTest extends QueueTestCommon {

    @Test
    public void utcZoneOffsetBuildsAndRollsAtConfiguredUtcTime() {
        SetTimeProvider timeProvider = new SetTimeProvider("2026/01/10T21:14:59");
        SingleChronicleQueueBuilder builder = ChronicleQueue.singleBuilder(getTmpDir())
                .testBlockSize()
                .rollCycle(RollCycles.FAST_DAILY)
                .rollTime(LocalTime.of(21, 15), ZoneOffset.UTC)
                .timeProvider(timeProvider);
        assertEquals(ZoneOffset.UTC, builder.rollTimeZone());

        try (SingleChronicleQueue queue = builder.build();
             ExcerptAppender appender = queue.createAppender();
             ExcerptTailer tailer = queue.createTailer()) {
            appender.writeText("before-roll");
            int cycleBefore = appender.cycle();

            timeProvider.advanceMillis(TimeUnit.SECONDS.toMillis(1));
            appender.writeText("after-roll");
            int cycleAfter = appender.cycle();

            assertEquals(cycleBefore + 1, cycleAfter);
            assertEquals("before-roll", tailer.readText());
            assertEquals("after-roll", tailer.readText());
        }
    }

    @Test
    public void utcZoneIdAndRollTimeZoneSetterBuildCleanly() {
        SingleChronicleQueueBuilder directUtc = ChronicleQueue.singleBuilder(getTmpDir())
                .testBlockSize()
                .rollCycle(RollCycles.FAST_DAILY)
                .rollTime(LocalTime.of(21, 15), ZoneId.of("UTC"));
        assertEquals(ZoneId.of("UTC"), directUtc.rollTimeZone());
        try (SingleChronicleQueue queue = directUtc.build();
             ExcerptAppender appender = queue.createAppender();
             ExcerptTailer tailer = queue.createTailer()) {
            appender.writeText("utc-zone-id");
            assertEquals("utc-zone-id", tailer.readText());
        }

        SingleChronicleQueueBuilder viaSetter = ChronicleQueue.singleBuilder(getTmpDir())
                .testBlockSize()
                .rollCycle(RollCycles.FAST_DAILY)
                .rollTime(LocalTime.of(21, 15), ZoneOffset.UTC)
                .rollTimeZone(ZoneId.of("UTC"));
        assertEquals(ZoneId.of("UTC"), viaSetter.rollTimeZone());
        try (SingleChronicleQueue queue = viaSetter.build();
             ExcerptAppender appender = queue.createAppender();
             ExcerptTailer tailer = queue.createTailer()) {
            appender.writeText("roll-time-zone-setter");
            assertEquals("roll-time-zone-setter", tailer.readText());
        }
    }

    @Test
    public void nonUtcNamedZoneThrowsIllegalStateException() {
        expectException("Non-UTC roll time zone is only supported in");
        SingleChronicleQueueBuilder builder = ChronicleQueue.singleBuilder(getTmpDir())
                .testBlockSize()
                .rollCycle(RollCycles.FAST_DAILY)
                .rollTime(LocalTime.of(21, 15), ZoneId.of("Europe/London"));
        try {
            assertThrows(IllegalStateException.class, builder::build);
        } finally {
            Closeable.closeQuietly(builder.metaStore());
        }

        SingleChronicleQueueBuilder viaSetter = ChronicleQueue.singleBuilder(getTmpDir())
                .testBlockSize()
                .rollCycle(RollCycles.FAST_DAILY)
                .rollTime(LocalTime.of(21, 15), ZoneOffset.UTC)
                .rollTimeZone(ZoneId.of("Europe/London"));
        try {
            assertThrows(IllegalStateException.class, viaSetter::build);
        } finally {
            Closeable.closeQuietly(viaSetter.metaStore());
        }
    }
}
