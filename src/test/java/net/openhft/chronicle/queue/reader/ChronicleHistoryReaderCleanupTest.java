/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.reader;

import com.sun.management.UnixOperatingSystemMXBean;
import net.openhft.chronicle.core.io.AbstractCloseable;
import net.openhft.chronicle.core.io.BackgroundResourceReleaser;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.impl.single.SingleChronicleQueue;
import net.openhft.chronicle.queue.impl.single.SingleChronicleQueueBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.management.ManagementFactory;
import java.lang.management.OperatingSystemMXBean;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ChronicleHistoryReaderCleanupTest {

    static final class ProbeHistoryReader extends ChronicleHistoryReader {
        ChronicleQueue openQueue() {
            return createQueue();
        }

        Object currentTailer() {
            return tailer;
        }
    }

    @TempDir
    Path dir;

    @Test
    void missingStartIndexClosesReadOnlyQueueAndTailerAndClearsTailerField() {
        AbstractCloseable.enableCloseableTracing();
        try {
            try (SingleChronicleQueue seed = SingleChronicleQueueBuilder.binary(dir.toFile()).build()) {
                seed.createAppender().writeText("seed");
            }
            try (ProbeHistoryReader reader = new ProbeHistoryReader()) {
                reader.withBasePath(dir);
                reader.withStartIndex(0x7fff_0000_0000L);
                IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class, reader::openQueue);
                assertTrue(thrown.getMessage().contains(Long.toHexString(0x7fff_0000_0000L)));
                assertNull(reader.currentTailer(), "failed createQueue() must clear tailer reference");
            }
            AbstractCloseable.assertCloseablesClosed();
        } finally {
            AbstractCloseable.disableCloseableTracing();
        }
    }

    @Test
    void repeatedStartIndexFailuresDoNotGrowFileDescriptors() {
        try (SingleChronicleQueue seed = SingleChronicleQueueBuilder.binary(dir.toFile()).build()) {
            seed.createAppender().writeText("seed");
        }
        try (ProbeHistoryReader warmup = new ProbeHistoryReader()) {
            warmup.withBasePath(dir);
            warmup.withStartIndex(0x7fff_0000_0000L);
            assertThrows(IllegalArgumentException.class, warmup::openQueue);
        }
        long before = openFds();
        for (int i = 0; i < 32; i++) {
            ProbeHistoryReader reader = new ProbeHistoryReader();
            reader.withBasePath(dir);
            reader.withStartIndex(0x7fff_0000_0001L + i);
            assertThrows(IllegalArgumentException.class, reader::openQueue);
            assertNull(reader.currentTailer());
        }
        long after = openFds();
        if (before >= 0 && after >= 0) {
            assertTrue(after - before <= 2,
                    "Expected no descriptor growth across 32 failed opens: before=" + before + " after=" + after);
        }
    }

    private static long openFds() {
        // Closed files are unmapped in the background, so finish that before counting.
        BackgroundResourceReleaser.releasePendingResources();
        OperatingSystemMXBean os = ManagementFactory.getOperatingSystemMXBean();
        if (os instanceof UnixOperatingSystemMXBean) {
            return ((UnixOperatingSystemMXBean) os).getOpenFileDescriptorCount();
        }
        return -1L;
    }
}
