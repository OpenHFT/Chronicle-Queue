/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.bytes.Bytes;
import net.openhft.chronicle.core.io.BackgroundResourceReleaser;
import net.openhft.chronicle.core.time.SetTimeProvider;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.wire.DocumentContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.BufferOverflowException;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class RawAppendRetryTest {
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
    void anOversizedRawAppendCanRetryTheSameIndex() {
        try (SingleChronicleQueue queue = openQueue(new SetTimeProvider());
             ExcerptAppender appender = queue.createAppender(); ExcerptTailer tailer = queue.createTailer()) {
            appender.writeText("initial");
            long next = appender.lastIndexAppended() + 1;
            Bytes<?> source = Bytes.wrapForRead(new byte[Math.toIntExact(queue.overlapSize() + 1)]);
            try {
                InternalAppender indexed = (InternalAppender) appender;
                assertThrows(BufferOverflowException.class, () -> indexed.writeBytes(next, source));
                assertEquals(0, source.readPosition());
                assertThrows(BufferOverflowException.class, () -> appender.writeBytes(source));
                source.readLimit(4);
                indexed.writeBytes(next, source);
                assertTrue(tailer.moveToIndex(next));
                try (DocumentContext dc = tailer.readingDocument()) {
                    assertTrue(dc.isPresent());
                    assertEquals(4, dc.wire().bytes().readRemaining());
                }
            } finally {
                source.releaseLast();
            }
        }
    }
}
