/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue;

import net.openhft.chronicle.core.time.SetTimeProvider;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.IOException;
import java.util.Date;
import java.util.concurrent.TimeUnit;

import static junit.framework.TestCase.assertEquals;
import static net.openhft.chronicle.queue.rollcycles.TestRollCycles.TEST_SECONDLY;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class QueueReadBackwardsTest extends QueueTestCommon {
    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    private File dataDir;
    private SetTimeProvider timeProvider;

    @Before
    public void setup() throws IOException {
        this.dataDir = temporaryFolder.newFolder();
        this.timeProvider = new SetTimeProvider(new Date().getTime());
    }

    @Test
    public void failedIndexSeekKeepsNextBackwardRecord() {
        assertMissingCyclePreservesPosition(true);
    }

    @Test
    public void failedCycleSeekKeepsNextBackwardRecord() {
        assertMissingCyclePreservesPosition(false);
    }

    private void assertMissingCyclePreservesPosition(boolean byIndex) {
        SetTimeProvider clock = new SetTimeProvider(TimeUnit.SECONDS.toNanos(1));
        try (ChronicleQueue queue = ChronicleQueue.singleBuilder(dataDir)
                .rollCycle(TEST_SECONDLY).timeProvider(clock).testBlockSize().build();
             ExcerptAppender writer = queue.createAppender();
             ExcerptTailer reader = queue.createTailer().direction(TailerDirection.BACKWARD)) {
            writer.writeText("first");
            long first = writer.lastIndexAppended();
            writer.writeText("second");
            long second = writer.lastIndexAppended();
            int missingCycle = TEST_SECONDLY.toCycle(first) + 1;
            clock.advanceMillis(2000);
            writer.writeText("later cycle");

            assertTrue(reader.moveToIndex(second));
            assertEquals("second", reader.readText());
            assertEquals(first, reader.index());
            if (byIndex)
                assertFalse(reader.moveToIndex(TEST_SECONDLY.toIndex(missingCycle, 0)));
            else
                assertFalse(reader.moveToCycle(missingCycle));
            assertEquals(first, reader.index());
            assertEquals("first", reader.readText());
            assertNull(reader.readText());
        }
    }

    @Test
    public void testReadBackwardsAfterWriteJustOneMessage() {
        RollCycles rollingCycle = RollCycles.DEFAULT;
        // Write a message to the queue
        try (ChronicleQueue queue = ChronicleQueue.singleBuilder(dataDir)
                .timeProvider(timeProvider)
                .rollCycle(rollingCycle)
                .build();
             final ExcerptAppender excerptAppender = queue.createAppender()) {
            excerptAppender.writeText("42");
        }

        // Wait less than the rolling cycle
        timeProvider.advanceMillis(TimeUnit.HOURS.toMillis(6));

        // Read backwards from the end
        try (ChronicleQueue queue = ChronicleQueue.singleBuilder(dataDir)
                .timeProvider(timeProvider)
                .rollCycle(rollingCycle)
                .build()) {
            ExcerptTailer tailer = queue.createTailer().toEnd().direction(TailerDirection.BACKWARD);
            // An exception is thrown here
            String read = tailer.readText();
            assertEquals("42", read);
        }
    }
}
