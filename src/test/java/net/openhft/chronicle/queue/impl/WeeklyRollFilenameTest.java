/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl;

import net.openhft.chronicle.queue.RollCycles;
import net.openhft.chronicle.core.time.SetTimeProvider;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.impl.single.SingleChronicleQueue;
import net.openhft.chronicle.queue.impl.single.SingleChronicleQueueBuilder;
import org.junit.Test;

import java.io.File;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Locale;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class WeeklyRollFilenameTest extends QueueTestCommon {
    @Test
    public void weeklyQueueReopensWithTheSameIndexAndPayload() {
        File path = getTmpDir();
        long time = Instant.parse("2020-12-31T12:00:00Z").toEpochMilli();
        long index;
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(path).testBlockSize()
                .rollCycle(RollCycles.WEEKLY).timeProvider(() -> time).build();
             ExcerptAppender appender = queue.createAppender()) {
            appender.writeText("before reopen");
            index = appender.lastIndexAppended();
        }
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(path).testBlockSize()
                .rollCycle(RollCycles.WEEKLY).timeProvider(() -> time).build();
             ExcerptTailer tailer = queue.createTailer()) {
            assertEquals(index, queue.firstIndex());
            assertEquals("before reopen", tailer.readText());
            assertNull(tailer.readText());
        }
    }

    @Test
    public void reopenedQueueTraversesTwoNonAdjacentWeeks() {
        Locale prior = Locale.getDefault(Locale.Category.FORMAT);
        try {
            for (Locale locale : new Locale[]{Locale.UK, Locale.US}) {
                Locale.setDefault(Locale.Category.FORMAT, locale);
                File path = new File(getTmpDir(), locale.toLanguageTag());
                SetTimeProvider time = new SetTimeProvider("2019-12-29T12:00:00");
                long first, last;
                try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(path).testBlockSize()
                        .rollCycle(RollCycles.WEEKLY).timeProvider(time).build();
                     ExcerptAppender appender = queue.createAppender()) {
                    appender.writeText("first week");
                    first = appender.lastIndexAppended();
                    time.advanceMillis(2L * RollCycles.WEEKLY.lengthInMillis());
                    appender.writeText("third week");
                    last = appender.lastIndexAppended();
                }
                String firstName = locale.equals(Locale.UK) ? "2019W52.cq4" : "2020W01.cq4";
                assertTrue(new File(path, firstName).isFile());
                try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(path).testBlockSize()
                        .rollCycle(RollCycles.WEEKLY).timeProvider(time).build();
                     ExcerptTailer tailer = queue.createTailer()) {
                    int lower = RollCycles.WEEKLY.toCycle(first);
                    int upper = RollCycles.WEEKLY.toCycle(last);
                    assertEquals(lower + 2, upper);
                    assertEquals(Arrays.asList((long) lower, (long) upper),
                            new ArrayList<>(queue.listCyclesBetween(lower, upper)));
                    assertTrue(tailer.moveToIndex(first));
                    assertEquals("first week", tailer.readText());
                    assertEquals("third week", tailer.readText());
                    assertTrue(tailer.moveToIndex(last));
                    assertEquals("third week", tailer.readText());
                }
            }
        } finally {
            Locale.setDefault(Locale.Category.FORMAT, prior);
        }
    }

    @Test
    public void filenamesRoundTripAcrossWeekBasedYearBoundaries() {
        Locale original = Locale.getDefault(Locale.Category.FORMAT);
        try {
            for (Locale locale : new Locale[]{Locale.US, Locale.UK, Locale.FRANCE}) {
                Locale.setDefault(Locale.Category.FORMAT, locale);
                for (long epoch : new long[]{0, RollCycles.WEEKLY.defaultEpoch(),
                        Instant.parse("2017-03-08T00:00:00Z").toEpochMilli()}) {
                    RollingResourcesCache cache = new RollingResourcesCache(
                            RollCycles.WEEKLY, epoch, File::new, File::getName);
                    int first = Math.toIntExact(Math.floorDiv(
                            Instant.parse("2018-12-16T00:00:00Z").toEpochMilli() - epoch,
                            RollCycles.WEEKLY.lengthInMillis()));
                    for (int cycle = first; cycle < first + 170; cycle++) {
                        RollingResourcesCache.Resource resource = cache.resourceFor(cycle);
                        String name = resource.text;
                        assertEquals(locale + " epoch=" + epoch + " tree key=" + name,
                                cycle, cache.toLong(resource.path).longValue());
                        assertEquals(locale + " epoch=" + epoch + " filename=" + name,
                                cycle, cache.parseCount(name));
                    }
                }
            }
        } finally {
            Locale.setDefault(Locale.Category.FORMAT, original);
        }
    }
}
