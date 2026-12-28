/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.core.time.SetTimeProvider;
import net.openhft.chronicle.queue.*;
import net.openhft.chronicle.queue.rollcycles.TestRollCycles;
import net.openhft.chronicle.wire.DocumentContext;
import org.junit.Test;

import java.io.File;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.Assert.*;

public class EndAfterIdleCyclesTest extends QueueTestCommon {
    @Test
    public void sparseEndSearchUsesTheExistingCycleDirectory() {
        File directory = getTmpDir();
        SetTimeProvider time = new SetTimeProvider();
        time.currentTimeMillis(1000);
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.single(directory)
                .rollCycle(TestRollCycles.TEST_SECONDLY).timeProvider(time).build();
             ExcerptAppender writer = queue.createAppender()) {
            writer.writeText("last");
            time.advanceMillis(64000);
            try (DocumentContext empty = writer.writingDocument()) {
                empty.rollbackOnClose();
            }
        }

        // Count discovery work during a normal small, valid, sparse directory traversal.
        AtomicInteger lookups = new AtomicInteger();
        SingleChronicleQueueBuilder builder = SingleChronicleQueueBuilder.single(directory)
                .rollCycle(TestRollCycles.TEST_SECONDLY).timeProvider(time).readOnly(true);
        builder.preBuild();
        try (SingleChronicleQueue queue = new SingleChronicleQueue(builder) {
            @Override
            public int firstCycle() {
                lookups.incrementAndGet();
                return super.firstCycle();
            }
        }; ExcerptTailer reader = queue.createTailer()) {
            reader.direction(TailerDirection.BACKWARD);
            lookups.set(0);
            reader.toEnd();
            assertTrue("First-cycle lookups across two files: " + lookups.get(), lookups.get() < 16);
            assertEquals("last", reader.readText());
        }
    }

    @Test
    public void findsTheLastRecordWhenTheNewestCycleIsEmpty() {
        SetTimeProvider time = new SetTimeProvider(1000);
        try (SingleChronicleQueue q = SingleChronicleQueueBuilder.single(getTmpDir())
                .rollCycle(TestRollCycles.TEST_SECONDLY).timeProvider(time).build();
             ExcerptAppender writer = q.createAppender()) {
            writer.writeText("last");
            long index = writer.lastIndexAppended();
            time.advanceMillis(17000);
            try (DocumentContext empty = writer.writingDocument()) {
                empty.rollbackOnClose();
            }
            try (ExcerptTailer reader = q.createTailer()) {
                assertEquals(index, reader.direction(TailerDirection.BACKWARD).toEnd().index());
                assertEquals("last", reader.readText());
            }
        }
    }
}
