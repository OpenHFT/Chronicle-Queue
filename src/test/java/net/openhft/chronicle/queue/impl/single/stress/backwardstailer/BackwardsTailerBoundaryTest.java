/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single.stress.backwardstailer;

import net.openhft.chronicle.core.io.IOTools;
import net.openhft.chronicle.core.time.SetTimeProvider;
import net.openhft.chronicle.queue.*;
import net.openhft.chronicle.queue.impl.single.SingleChronicleQueue;
import net.openhft.chronicle.queue.impl.single.SingleChronicleQueueBuilder;
import net.openhft.chronicle.queue.rollcycles.TestRollCycles;
import org.jetbrains.annotations.NotNull;
import org.junit.Before;
import org.junit.Test;
import org.junit.rules.Timeout;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

@RunWith(Parameterized.class)
public class BackwardsTailerBoundaryTest extends QueueTestCommon {

    private static final Logger log = LoggerFactory.getLogger(BackwardsTailerBoundaryTest.class);

    private SetTimeProvider timeProvider;

    private final RollCycle rollCycle;

    public BackwardsTailerBoundaryTest(RollCycle rollCycle) {
        // Cross-roll seeks can be slow on systems that remap each store.
        globalTimeout = Timeout.seconds(180);
        this.rollCycle = rollCycle;
    }

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> data() {
        final List<Object[]> data = new ArrayList<>();
        data.add(new Object[]{TestRollCycles.TEST4_DAILY});
        return data;
    }

    @Before
    public void before() {
        timeProvider = new SetTimeProvider();
    }

    @Test
    public void verifyConsistency() {
        @NotNull File path = getTmpDir();
        IOTools.deleteDirWithFiles(path);
        try (SingleChronicleQueue queue = createQueue(path, rollCycle);
             ExcerptAppender appender = queue.createAppender();
             ExcerptTailer tailer = queue.createTailer().direction(TailerDirection.BACKWARD)) {

            org.junit.Assert.assertEquals("fixture mapping budget",
                    Math.max(net.openhft.chronicle.queue.impl.single.SingleChronicleQueueBuilder.SMALL_BLOCK_SIZE,
                            32L * queue.indexCount()), queue.blockSize());

            assertEquals("Backwards tailer should start at index 0 when no queue data", 0, tailer.index());

            int indexSpacing = rollCycle.defaultIndexSpacing();
            long messagesPerCycle = (long) indexSpacing * rollCycle.defaultIndexCount() * 5;
            long firstIndexInCycle = 0;

            for (int i = 0; i < messagesPerCycle * 5; i++) {
                advanceTimeBeforeRollCycleFills(i, messagesPerCycle, queue);
                long lastIndexAppended = writeDataToQueue(appender, i, queue);

                if (i % messagesPerCycle == 0)
                    firstIndexInCycle = lastIndexAppended;

                tailer.toEnd();
                assertEquals(lastIndexAppended, tailer.index());

                // Start each indexed excerpt from the first roll, including every roll transition.
                // Between index entries, rewind within the current roll to avoid reopening two stores.
                long restartIndex = (i + 1) % indexSpacing == 0 ? 0L : firstIndexInCycle;
                assertTrue(tailer.moveToIndex(restartIndex));
            }

        } finally {
            IOTools.deleteDirWithFiles(path);
        }
    }

    private static long writeDataToQueue(ExcerptAppender appender, int i, SingleChronicleQueue queue) {
        appender.writeText(Integer.toString(i));
        long lastIndexAppended = appender.lastIndexAppended();
        int cycle = queue.rollCycle().toCycle(lastIndexAppended);
        long sequenceNumber = queue.rollCycle().toSequenceNumber(lastIndexAppended);
        log.debug("cycle={}, sequenceNumber={}", cycle, sequenceNumber);
        return lastIndexAppended;
    }

    private void advanceTimeBeforeRollCycleFills(int i, long messagesPerCycle, SingleChronicleQueue queue) {
        if (i > 0 && i % messagesPerCycle == 0) {
            log.info("Advancing time to move to next cycle. Current cycle={}", queue.cycle());
            timeProvider.advanceMillis(rollCycle.lengthInMillis());
        }
    }

    @NotNull
    private SingleChronicleQueue createQueue(File path,
                                             RollCycle rollCycle) {
        return SingleChronicleQueueBuilder
                .builder()
                // Each roll holds only 640 short messages, so use small blocks for the five roll files.
                .testBlockSize()
                .timeProvider(timeProvider)
                .path(path)
                .rollCycle(rollCycle)
                .build();
    }
}
