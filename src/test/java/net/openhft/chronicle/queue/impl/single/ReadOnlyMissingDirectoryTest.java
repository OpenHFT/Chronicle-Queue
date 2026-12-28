/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.core.time.SetTimeProvider;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.RollCycles;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

@DisabledOnOs(OS.WINDOWS)
class ReadOnlyMissingDirectoryTest {
    @TempDir Path directory;
    private final SetTimeProvider clock = new SetTimeProvider(1700000000000L);

    @Test
    void pollingBeforeTheWriterArrivesLeavesMissingParentsAlone() throws Exception {
        Path parent = directory.resolve("feeds");
        Path data = parent.resolve("prices");
        try (SingleChronicleQueue reader = open(data, true); ExcerptTailer tailer = reader.createTailer()) {
            assertTrue(reader.isReadOnly());
            assertNull(tailer.readText());
            assertFalse(Files.exists(parent), "Opening and polling created a queue directory");
            try (SingleChronicleQueue writer = open(data, false); ExcerptAppender appender = writer.createAppender()) {
                appender.writeText("first");
                clock.advanceMillis(5000);
                assertEquals("first", tailer.readText());
                assertNull(tailer.readText());
            }
        }
        try (SingleChronicleQueue reader = open(data, true); ExcerptTailer tailer = reader.createTailer()) {
            assertEquals("first", tailer.readText());
        }
    }

    private SingleChronicleQueue open(Path path, boolean readOnly) {
        return SingleChronicleQueueBuilder.binary(path.toFile()).testBlockSize().rollCycle(RollCycles.FAST_DAILY)
                .timeProvider(clock).readOnly(readOnly).build();
    }
}
