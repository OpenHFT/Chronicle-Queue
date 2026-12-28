/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.core.time.SetTimeProvider;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.TailerDirection;
import net.openhft.chronicle.queue.TailerState;
import net.openhft.chronicle.wire.DocumentContext;
import org.junit.Before;
import org.junit.Test;

import java.io.File;

import static net.openhft.chronicle.queue.rollcycles.TestRollCycles.TEST_SECONDLY;
import static org.junit.Assert.*;

/**
 * Reads backwards from one past the last excerpt of a cycle, before and after a later cycle exists.
 */
public class BackwardFromEndOfRolledCycleTest extends QueueTestCommon {
    private final SetTimeProvider clock = new SetTimeProvider(1_000_000_000L);
    private File dir;

    @Before
    public void createDir() {
        dir = getTmpDir();
    }

    private ChronicleQueue queue() {
        return SingleChronicleQueueBuilder.binary(dir)
                .rollCycle(TEST_SECONDLY).timeProvider(clock).testBlockSize().build();
    }

    private static String readAll(ExcerptTailer tailer) {
        StringBuilder sb = new StringBuilder();
        for (String text; (text = tailer.readText()) != null; )
            sb.append(text);
        return sb.toString();
    }

    private void append(ExcerptAppender appender, String... texts) {
        for (String text : texts)
            appender.writeText(text);
    }

    @Test
    public void namedTailerReadsBackFromSavedPosition() {
        try (ChronicleQueue queue = queue();
             ExcerptAppender appender = queue.createAppender()) {
            append(appender, "1", "2", "3");
            clock.advanceMillis(1000);
            append(appender, "4", "5", "6");
            try (ExcerptTailer tailer = queue.createTailer("named")) {
                assertEquals("123456", readAll(tailer));
            }
            clock.advanceMillis(1000);
            append(appender, "7");
        }

        try (ChronicleQueue queue = queue();
             ExcerptTailer tailer = queue.createTailer("named")) {
            tailer.direction(TailerDirection.BACKWARD);
            assertEquals("654321", readAll(tailer));
            assertNull(tailer.readText());

            tailer.direction(TailerDirection.FORWARD).toStart();
            assertEquals("1234567", readAll(tailer));
        }
    }

    @Test
    public void seekToOnePastTheLastExcerptThenReadBack() {
        try (ChronicleQueue queue = queue();
             ExcerptAppender appender = queue.createAppender();
             ExcerptTailer tailer = queue.createTailer()) {
            append(appender, "1", "2", "3");
            clock.advanceMillis(1000);
            append(appender, "4", "5", "6");
            final long end = appender.lastIndexAppended() + 1;

            assertFalse(tailer.moveToIndex(end));
            tailer.direction(TailerDirection.BACKWARD);
            assertEquals("control: the cycle has not rolled", "654321", readAll(tailer));

            clock.advanceMillis(1000);
            append(appender, "7");

            tailer.direction(TailerDirection.FORWARD);
            assertFalse(tailer.moveToIndex(end));
            assertEquals(TailerState.END_OF_CYCLE, tailer.state());
            tailer.direction(TailerDirection.BACKWARD);
            assertEquals("654321", readAll(tailer));

            assertTrue("control: an existing index", tailer.moveToIndex(end - 1));
            assertEquals("654321", readAll(tailer));
        }
    }

    @Test
    public void skipsMissingAndEmptyCyclesWhenReadingBack() {
        try (ChronicleQueue queue = queue();
             ExcerptAppender appender = queue.createAppender();
             ExcerptTailer tailer = queue.createTailer()) {
            append(appender, "1", "2");
            // no file for the next cycle, then one with no excerpts
            clock.advanceMillis(2000);
            try (DocumentContext dc = appender.writingDocument()) {
                dc.wire().write("text").text("rolled back");
                dc.rollbackOnClose();
            }
            final int emptyCycle = queue.rollCycle().current(clock, 0);
            clock.advanceMillis(1000);
            append(appender, "3");

            assertFalse(tailer.moveToIndex(queue.rollCycle().toIndex(emptyCycle, 0)));
            tailer.direction(TailerDirection.BACKWARD);
            assertEquals("21", readAll(tailer));
        }
    }

    @Test
    public void nothingBeforeAnEmptyFirstCycle() {
        try (ChronicleQueue queue = queue();
             ExcerptAppender appender = queue.createAppender();
             ExcerptTailer tailer = queue.createTailer()) {
            try (DocumentContext dc = appender.writingDocument()) {
                dc.wire().write("text").text("rolled back");
                dc.rollbackOnClose();
            }
            final int emptyCycle = queue.rollCycle().current(clock, 0);
            clock.advanceMillis(1000);
            append(appender, "1");

            assertFalse(tailer.moveToIndex(queue.rollCycle().toIndex(emptyCycle, 0)));
            tailer.direction(TailerDirection.BACKWARD);
            assertNull(tailer.readText());
            assertNull(tailer.readText());
            tailer.direction(TailerDirection.FORWARD).toStart();
            assertEquals("1", readAll(tailer));
        }
    }
}
