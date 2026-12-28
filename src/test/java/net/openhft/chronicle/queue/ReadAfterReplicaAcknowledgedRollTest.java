/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue;

import net.openhft.chronicle.core.time.SetTimeProvider;
import net.openhft.chronicle.queue.impl.single.SingleChronicleQueueBuilder;
import org.junit.Test;

import static net.openhft.chronicle.queue.rollcycles.TestRollCycles.TEST_SECONDLY;
import static org.junit.Assert.*;

/**
 * Sets the acknowledged index directly, in place of a replica.
 */
public class ReadAfterReplicaAcknowledgedRollTest extends QueueTestCommon {

    @Test
    public void readsPastARollOnceAcknowledgedInTheNextCycle() {
        acknowledgedInTheNextCycle(false);
    }

    @Test
    public void readsPastARollOnceAcknowledgedInTheNextCycleWithCheck() {
        acknowledgedInTheNextCycle(true);
    }

    @Test
    public void acknowledgementMayAdvancePastUnreadMessagesInTheSameCycle() {
        try (ChronicleQueue queue = SingleChronicleQueueBuilder.single(getTmpDir().getAbsolutePath()).testBlockSize().build();
             ExcerptAppender appender = queue.createAppender();
             ExcerptTailer strict = queue.createTailer();
             ExcerptTailer custom = queue.createTailer()) {
            strict.readAfterReplicaAcknowledged(true);
            custom.acknowledgedIndexReplicatedCheck((index, ack) -> index == ack);
            appender.writeText("one");
            appender.writeText("two");
            queue.lastAcknowledgedIndexReplicated(appender.lastIndexAppended());
            appender.writeText("three");
            assertNull("honour an explicit equality predicate", custom.readText());
            assertEquals("one", strict.readText());
            assertEquals("two", strict.readText());
            assertNull(strict.readText());
            queue.lastAcknowledgedIndexReplicated(appender.lastIndexAppended());
            assertEquals("three", strict.readText());
        }
    }
    private void acknowledgedInTheNextCycle(boolean withCheck) {
        SetTimeProvider timeProvider = new SetTimeProvider(1_000_000_000L);
        try (ChronicleQueue queue = SingleChronicleQueueBuilder.single(getTmpDir().getAbsolutePath())
                .timeProvider(timeProvider)
                .rollCycle(TEST_SECONDLY).testBlockSize().build();
             ExcerptAppender appender = queue.createAppender();
             ExcerptTailer tailer = queue.createTailer();
             ExcerptTailer late = queue.createTailer()) {
            for (ExcerptTailer t : new ExcerptTailer[]{tailer, late}) {
                if (withCheck)
                    t.acknowledgedIndexReplicatedCheck((index, lastSequenceAck) -> index <= lastSequenceAck);
                else
                    t.readAfterReplicaAcknowledged(true);
            }

            appender.writeText("one");
            assertNull(tailer.readText());
            queue.lastAcknowledgedIndexReplicated(appender.lastIndexAppended());
            assertEquals("one", tailer.readText());
            assertNull(tailer.readText());

            // the first excerpt after the roll is withheld until it is acknowledged
            timeProvider.advanceMillis(1000);
            appender.writeText("two");
            assertNull(tailer.readText());
            queue.lastAcknowledgedIndexReplicated(appender.lastIndexAppended());
            assertEquals("two", tailer.readText());
            assertNull(tailer.readText());

            // a tailer which is still in an earlier cycle than the ack
            assertEquals("one", late.readText());
            assertEquals("two", late.readText());

            appender.writeText("three");
            assertNull(tailer.readText());
            assertNull(late.readText());
        }
    }
}
