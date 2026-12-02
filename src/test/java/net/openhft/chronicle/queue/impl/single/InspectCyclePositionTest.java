/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.core.time.SetTimeProvider;
import net.openhft.chronicle.queue.*;
import net.openhft.chronicle.queue.rollcycles.TestRollCycles;
import org.junit.Test;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import static org.junit.Assert.*;

public class InspectCyclePositionTest extends QueueTestCommon {
    @Test
    public void backwardInspectionPreservesTheNextRecord() {
        SetTimeProvider clock = new SetTimeProvider(0);
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.single(getTmpDir())
                .rollCycle(TestRollCycles.TEST_SECONDLY).timeProvider(clock).build();
             ExcerptAppender appender = queue.createAppender();
             ExcerptTailer reader = queue.createTailer()) {
            appender.writeText("earlier");
            clock.advanceMillis(2000);
            appender.writeText("middle");
            long middle = appender.lastIndexAppended();
            appender.writeText("last");
            reader.direction(TailerDirection.BACKWARD);
            assertTrue(reader.moveToIndex(middle));
            assertEquals(1, reader.excerptsInCycle(queue.firstCycle()));
            assertEquals(-1, reader.excerptsInCycle(queue.firstCycle() + 1));
            assertEquals(middle, reader.index());
            assertEquals("middle", reader.readText());
            assertEquals("earlier", reader.readText());
        }
    }

    @Test
    public void rangeCountingHonoursTheTailerReturnedByTheQueue() {
        SetTimeProvider clock = new SetTimeProvider(0);
        SingleChronicleQueueBuilder builder = SingleChronicleQueueBuilder.single(getTmpDir())
                .rollCycle(TestRollCycles.TEST_SECONDLY).timeProvider(clock);
        builder.preBuild();
        List<Integer> inspected = new ArrayList<>();
        try (SingleChronicleQueue queue = new SingleChronicleQueue(builder) {
            @Override
            public ExcerptTailer createTailer() {
                ExcerptTailer delegate = super.createTailer();
                return (ExcerptTailer) Proxy.newProxyInstance(ExcerptTailer.class.getClassLoader(),
                        new Class<?>[]{ExcerptTailer.class}, (proxy, method, args) -> {
                            if (method.getName().equals("excerptsInCycle"))
                                inspected.add((Integer) args[0]);
                            try {
                                return method.invoke(delegate, args);
                            } catch (InvocationTargetException e) {
                                throw e.getCause();
                            }
                        });
            }
        }; ExcerptAppender appender = queue.createAppender()) {
            appender.writeText("a");
            long first = appender.lastIndexAppended();
            clock.advanceMillis(2000);
            appender.writeText("b");
            clock.advanceMillis(2000);
            appender.writeText("c");
            assertEquals(2, queue.countExcerpts(first, appender.lastIndexAppended()));
            assertEquals(Arrays.asList(queue.firstCycle(), queue.firstCycle() + 2), inspected);
        }
    }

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
