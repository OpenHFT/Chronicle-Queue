/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.bytes.Bytes;
import net.openhft.chronicle.bytes.MappedBytes;
import net.openhft.chronicle.core.io.BackgroundResourceReleaser;
import net.openhft.chronicle.core.time.SetTimeProvider;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.wire.DocumentContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;

import static net.openhft.chronicle.wire.Wires.SPB_HEADER_SIZE;
import static org.junit.jupiter.api.Assertions.*;

class StructuredDocumentWindowTest {
    @AfterEach
    void releaseQueueMappings() {
        // JUnit deletes the temporary directory immediately after this callback.
        BackgroundResourceReleaser.releasePendingResources();
    }

    private static final int BLOCK = 1 << 20;

    @TempDir
    Path directory;

    private SingleChronicleQueue openQueue(SetTimeProvider clock) {
        return SingleChronicleQueueBuilder.binary(directory.toFile()).blockSize(BLOCK)
                .indexCount(16).indexSpacing(64).timeProvider(clock).build();
    }

    @Test
    void openingDocumentUsesTheBlockAndTheLastHeaderGetsTheOverlap() {
        SetTimeProvider clock = new SetTimeProvider(1_700_000_000_000L * 1_000_000);
        char[] chars = new char[300_000];
        Arrays.fill(chars, 's');
        String snapshot = new String(chars);
        long snapshotIndex;
        try (SingleChronicleQueue queue = openQueue(clock); ExcerptAppender appender = queue.createAppender()) {
            appender.writeText("previous roll");
            int previousCycle = appender.cycle();
            clock.advanceMillis(TimeUnit.DAYS.toMillis(1));
            long documentSize;
            try (DocumentContext dc = appender.writingDocument()) {
                MappedBytes bytes = (MappedBytes) dc.wire().bytes();
                long body = bytes.writePosition();
                long header = body - SPB_HEADER_SIZE;
                assertTrue(header > 0 && header < BLOCK / 8, "first application header at " + header);
                assertNotEquals(previousCycle, appender.cycle());
                assertEquals(BLOCK + queue.overlapSize() - body, bytes.writeRemaining());
                dc.wire().write("snapshot").text(snapshot);
                documentSize = bytes.writePosition() - body;
                assertTrue(documentSize > queue.overlapSize());
            }
            snapshotIndex = appender.lastIndexAppended();
            try (DocumentContext dc = appender.writingDocument()) {
                Bytes<?> bytes = dc.wire().bytes();
                bytes.writeSkip(BLOCK - SPB_HEADER_SIZE - bytes.writePosition());
            }
            try (DocumentContext dc = appender.writingDocument()) {
                Bytes<?> bytes = dc.wire().bytes();
                assertEquals(BLOCK, bytes.writePosition());
                assertEquals(queue.overlapSize(), bytes.writeRemaining());
                assertTrue(documentSize > bytes.writeRemaining());
                dc.wire().write("event").text("at the boundary");
                bytes.writeSkip(bytes.writeRemaining());
            }
            appender.writeText("following record");
        }
        try (SingleChronicleQueue queue = openQueue(clock); ExcerptTailer tailer = queue.createTailer()) {
            assertTrue(tailer.moveToIndex(snapshotIndex));
            try (DocumentContext dc = tailer.readingDocument()) {
                assertEquals(snapshot, dc.wire().read("snapshot").text());
            }
            try (DocumentContext dc = tailer.readingDocument()) {
                assertTrue(dc.isPresent());
            }
            try (DocumentContext dc = tailer.readingDocument()) {
                assertEquals("at the boundary", dc.wire().read("event").text());
            }
            assertEquals("following record", tailer.readText());
        }
    }
}
