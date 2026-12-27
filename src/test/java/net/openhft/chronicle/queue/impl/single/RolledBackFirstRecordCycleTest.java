/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.core.time.SetTimeProvider;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.rollcycles.TestRollCycles;
import net.openhft.chronicle.wire.DocumentContext;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.Assert.assertEquals;

public class RolledBackFirstRecordCycleTest extends QueueTestCommon {

    @Rule
    public final TemporaryFolder queueDirectory = new TemporaryFolder();

    @Test
    public void rollbackOfFirstRecordInMiddleCycleDoesNotHideLaterRolls() throws IOException {
        SetTimeProvider time = new SetTimeProvider(0L);
        long cycleLen = TestRollCycles.TEST_DAILY.lengthInMillis();

        try (ChronicleQueue queue = ChronicleQueue.singleBuilder(queueDirectory.newFolder("q"))
                .testBlockSize()
                .rollCycle(TestRollCycles.TEST_DAILY)
                .timeProvider(time)
                .build();
             ExcerptAppender appender = queue.createAppender()) {

            // Write at least two records in cycle N so lastPosition in cycle N is non-zero.
            appender.writeText("cycle-N-1");
            appender.writeText("cycle-N-2");

            // Roll into cycle N+1 and roll back its first record with the same appender.
            time.advanceMillis(cycleLen);
            try (DocumentContext dc = appender.writingDocument()) {
                dc.wire().write("msg").text("rolled-back");
                dc.rollbackOnClose();
            }

            // Advance into cycle N+2 and write with the same appender.
            time.advanceMillis(cycleLen);
            appender.writeText("cycle-N2-1");

            List<String> read = new ArrayList<>();
            try (ExcerptTailer tailer = queue.createTailer()) {
                String text;
                while ((text = tailer.readText()) != null) {
                    read.add(text);
                }
            }
            assertEquals(Arrays.asList("cycle-N-1", "cycle-N-2", "cycle-N2-1"), read);
        }
    }
}
