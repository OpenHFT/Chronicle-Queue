/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.core.time.SetTimeProvider;
import net.openhft.chronicle.queue.*;
import net.openhft.chronicle.queue.rollcycles.TestRollCycles;
import org.junit.Test;
import static org.junit.Assert.*;

public class InspectCyclePositionTest extends QueueTestCommon {
    @Test
    public void inspectingPresentAndAbsentCyclesPreservesTheNextRecord() {
        SetTimeProvider time = new SetTimeProvider(1000);
        try (SingleChronicleQueue q = SingleChronicleQueueBuilder.single(getTmpDir())
                .rollCycle(TestRollCycles.TEST_SECONDLY).timeProvider(time).build();
             ExcerptAppender app = q.createAppender()) {
            app.writeText("one");
            app.writeText("two");
            app.writeText("three");
            time.advanceMillis(5000);
            app.writeText("four");
            try (ExcerptTailer reader = q.createTailer()) {
                assertEquals("one", reader.readText());
                assertEquals("two", reader.readText());
                long next = reader.index();
                assertEquals(3, reader.excerptsInCycle(q.firstCycle()));
                assertEquals(1, reader.excerptsInCycle(q.lastCycle()));
                assertEquals(-1, reader.excerptsInCycle(q.firstCycle() + 2));
                assertEquals(next, reader.index());
                assertEquals("three", reader.readText());
            }
        }
    }
}
