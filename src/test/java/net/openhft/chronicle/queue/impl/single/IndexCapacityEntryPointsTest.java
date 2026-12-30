/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.bytes.Bytes;
import net.openhft.chronicle.core.io.BackgroundResourceReleaser;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.wire.DocumentContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicLong;

import static net.openhft.chronicle.queue.rollcycles.TestRollCycles.TEST2_DAILY;
import static net.openhft.chronicle.queue.rollcycles.TestRollCycles.TEST_DAILY;
import static org.junit.jupiter.api.Assertions.*;

class IndexCapacityEntryPointsTest {
    @AfterEach
    void releaseQueueMappings() {
        // JUnit deletes the temporary directory immediately after this callback.
        BackgroundResourceReleaser.releasePendingResources();
    }

    @TempDir
    Path directory;

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void rawAndExactWritesPreserveTheLastIndex(boolean exact) {
        AtomicLong time = new AtomicLong(10L * TEST2_DAILY.lengthInMillis());
        boolean unindexed = Boolean.getBoolean("queue.ignoreIndexingFailure");
        long last = TEST2_DAILY.toIndex(10, 63);
        try (SingleChronicleQueue queue = openReducedCapacity(time);
             ExcerptAppender appender = queue.createAppender()) {
            for (int i = 0; i < 64; i++)
                appender.writeText("entry-" + i);
            assertEquals(last, appender.lastIndexAppended());
            try (DocumentContext dc = appender.writingDocument(true)) {
                dc.wire().write("notice").text("cycle is full");
            }
            Bytes<?> payload = Bytes.from("boundary");
            try {
                Runnable write = exact ? () -> ((InternalAppender) appender).writeBytes(last + 1, payload)
                        : () -> appender.writeBytes(payload);
                if (unindexed)
                    write.run();
                else {
                    assertThrows(IllegalStateException.class, write::run);
                    assertEquals(last, appender.lastIndexAppended());
                }
            } finally {
                payload.releaseLast();
            }
            time.addAndGet(TEST2_DAILY.lengthInMillis());
            appender.writeText("after-roll");
        }
        try (SingleChronicleQueue queue = openReducedCapacity(time);
             ExcerptTailer tailer = queue.createTailer()) {
            assertTrue(tailer.moveToIndex(last));
            assertEquals("entry-63", tailer.readText());
            if (unindexed) {
                try (DocumentContext dc = tailer.readingDocument()) {
                    assertTrue(dc.isPresent());
                    assertEquals("boundary", dc.wire().bytes().toString());
                }
            }
            assertEquals("after-roll", tailer.readText());
            assertNull(tailer.readText());
            if (unindexed) {
                assertTrue(tailer.moveToIndex(last + 1));
                try (DocumentContext dc = tailer.readingDocument()) {
                    assertEquals("boundary", dc.wire().bytes().toString());
                }
            } else {
                assertFalse(tailer.moveToIndex(last + 1));
            }
        }
    }

    @Test
    void exactWriteOutsideRollCycleCapacityThrowsIllegalArgument() {
        AtomicLong time = new AtomicLong(10L * TEST_DAILY.lengthInMillis());
        long last = TEST_DAILY.toIndex(10, 63);
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(directory.resolve("default-cap").toFile())
                .testBlockSize().rollCycle(TEST_DAILY).timeProvider(time::get).build();
             ExcerptAppender appender = queue.createAppender()) {
            for (int i = 0; i < 64; i++)
                appender.writeText("entry-" + i);
            assertEquals(last, appender.lastIndexAppended());
            Bytes<?> payload = Bytes.from("boundary");
            try {
                assertThrows(IllegalArgumentException.class, () -> ((InternalAppender) appender).writeBytes(last + 1, payload));
                assertEquals(last, appender.lastIndexAppended());
            } finally {
                payload.releaseLast();
            }
        }
    }

    private SingleChronicleQueue openReducedCapacity(AtomicLong time) {
        return SingleChronicleQueueBuilder.binary(directory.toFile()).testBlockSize()
                .rollCycle(TEST2_DAILY).indexCount(8).indexSpacing(1).timeProvider(time::get).build();
    }
}
