/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.core.io.BackgroundResourceReleaser;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static net.openhft.chronicle.queue.rollcycles.TestRollCycles.TEST2_DAILY;
import static org.junit.jupiter.api.Assertions.*;

class IndexCapacityDeliveryTest {
    @AfterEach
    void releaseQueueMappings() {
        // JUnit deletes the temporary directory immediately after this callback.
        BackgroundResourceReleaser.releasePendingResources();
    }

    @TempDir
    Path directory;
    final AtomicLong time = new AtomicLong(10L * TEST2_DAILY.lengthInMillis());

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void acceptedRecordsSurviveReopenAndRetry(boolean overrideGeometry) {
        boolean unindexed = Boolean.getBoolean("queue.ignoreIndexingFailure");
        int capacity = overrideGeometry ? 64 : 512;
        List<String> expected = new ArrayList<>();
        try (SingleChronicleQueue queue = open(overrideGeometry);
             ExcerptAppender appender = queue.createAppender()) {
            for (int i = 0; i < capacity; i++) {
                String value = "entry-" + i;
                appender.writeText(value);
                expected.add(value);
            }
            if (unindexed) {
                appender.writeText("boundary");
                expected.add("boundary");
            } else {
                assertThrows(IllegalStateException.class, () -> appender.writeText("boundary"));
            }
        }
        time.addAndGet(TEST2_DAILY.lengthInMillis());
        try (SingleChronicleQueue queue = open(overrideGeometry);
             ExcerptAppender appender = queue.createAppender()) {
            String value = unindexed ? "next" : "retry";
            appender.writeText(value);
            expected.add(value);
        }
        try (SingleChronicleQueue queue = open(overrideGeometry);
             ExcerptTailer tailer = queue.createTailer()) {
            for (int i = 0; i < expected.size(); i++)
                assertEquals(expected.get(i), tailer.readText(), "sequential delivery at " + i);
            assertNull(tailer.readText());
        }
    }

    private SingleChronicleQueue open(boolean overrideGeometry) {
        SingleChronicleQueueBuilder builder = SingleChronicleQueueBuilder.binary(directory.toFile())
                .testBlockSize().rollCycle(TEST2_DAILY).timeProvider(time::get);
        if (overrideGeometry)
            builder.indexCount(8).indexSpacing(1);
        return builder.build();
    }
}
