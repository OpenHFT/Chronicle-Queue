/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.internal.reader;

import net.openhft.chronicle.core.OS;
import net.openhft.chronicle.core.time.SetTimeProvider;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.impl.single.SingleChronicleQueueBuilder;
import net.openhft.chronicle.queue.reader.ChronicleReader;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static net.openhft.chronicle.queue.rollcycles.TestRollCycles.TEST_SECONDLY;
import static org.junit.Assert.*;
import static org.junit.Assume.assumeFalse;

public class ChronicleReaderStartIndexTest extends QueueTestCommon {
    private final List<String> output = new CopyOnWriteArrayList<>();
    private final SetTimeProvider clock = new SetTimeProvider(1_000_000_000L);
    private File dir;
    private long lastInFirstCycle;
    private long lastIndex;

    @Before
    public void createQueue() {
        assumeFalse("Read-only mode is not supported on Windows", OS.isWindows());
        dir = getTmpDir();
        try (ChronicleQueue queue = queue();
             ExcerptAppender appender = queue.createAppender()) {
            appender.writeText("1");
            appender.writeText("2");
            lastInFirstCycle = appender.lastIndexAppended();
            // leaves a cycle without a file
            clock.advanceMillis(2000);
            appender.writeText("3");
            appender.writeText("4");
            lastIndex = appender.lastIndexAppended();
        }
    }

    private ChronicleQueue queue() {
        return SingleChronicleQueueBuilder.binary(dir)
                .rollCycle(TEST_SECONDLY).timeProvider(clock).testBlockSize().build();
    }

    private ChronicleReader reader(long startIndex) {
        return new ChronicleReader().withBasePath(dir.toPath())
                .withMessageSink(s -> output.add(s.replaceAll("[\"\n]", "")))
                .suppressDisplayIndex()
                .withStartIndex(startIndex);
    }

    @Test(timeout = 30_000)
    public void existingIndex() {
        reader(lastInFirstCycle).execute();
        assertEquals(Arrays.asList("2", "3", "4"), output);
    }

    @Test(timeout = 30_000)
    public void onePastTheEndOfARolledCycleContinuesWithTheNext() {
        reader(lastInFirstCycle + 1).execute();
        assertEquals(Arrays.asList("3", "4"), output);
    }

    @Test(timeout = 30_000)
    public void failsForAnIndexThatCanNoLongerBeWritten() {
        final int cycle = TEST_SECONDLY.toCycle(lastInFirstCycle);
        for (long index : new long[]{lastInFirstCycle + 5, TEST_SECONDLY.toIndex(cycle + 1, 0)}) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> reader(index).execute());
            assertTrue(e.getMessage(), e.getMessage().contains(Long.toHexString(index)));
        }
        assertThrows(IllegalArgumentException.class, () -> reader(lastInFirstCycle + 1).inReverseOrder().execute());
        assertEquals(0, output.size());
    }

    @Test(timeout = 30_000)
    public void waitsForAnIndexInTheLastCycle() throws InterruptedException {
        final Thread thread = new Thread(() -> reader(lastIndex + 1).execute(), "reader");
        thread.start();
        while (output.isEmpty())
            Thread.sleep(10);
        assertEquals("Waiting for startIndex " + Long.toHexString(lastIndex + 1), output.get(0));

        try (ChronicleQueue queue = queue();
             ExcerptAppender appender = queue.createAppender()) {
            appender.writeText("5");
        }
        thread.join();
        assertEquals("5", output.get(1));
        assertEquals(2, output.size());
    }
}
