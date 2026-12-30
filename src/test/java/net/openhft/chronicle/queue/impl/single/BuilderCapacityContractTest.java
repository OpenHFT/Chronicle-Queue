/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.bytes.MappedFile;
import net.openhft.chronicle.bytes.SyncMode;
import net.openhft.chronicle.core.io.BackgroundResourceReleaser;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.rollcycles.LargeRollCycles;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static net.openhft.chronicle.queue.impl.single.SingleChronicleQueueBuilder.SMALL_BLOCK_SIZE;
import static org.junit.jupiter.api.Assertions.assertEquals;

class BuilderCapacityContractTest {
    @AfterEach
    void releaseQueueMappings() {
        // JUnit deletes the temporary directory immediately after this callback.
        BackgroundResourceReleaser.releasePendingResources();
    }

    @Test
    void effectiveBlockFitsPlatformAndIndex() {
        SingleChronicleQueueBuilder builder = SingleChronicleQueueBuilder.builder().indexCount(8).blockSize(1);
        assertEquals(Math.max(SMALL_BLOCK_SIZE, 32L * 8), builder.blockSize());
        builder.indexCount(32_768);
        assertEquals(Math.max(SMALL_BLOCK_SIZE, 1L << 20), builder.blockSize());
        builder.blockSize(16L << 20);
        assertEquals(16L << 20, builder.blockSize());
    }

    @Test
    void supportedIndexCountCanBeBuiltAndReopened(@TempDir Path dir) {
        try (SingleChronicleQueue queue = sizedQueue(dir);
             ExcerptAppender writer = queue.createAppender()) {
            assertEquals(32_768, queue.indexCount());
            writer.writeText("sizing");
        }
        try (SingleChronicleQueue queue = sizedQueue(dir);
             ExcerptTailer reader = queue.createTailer()) {
            assertEquals(32_768, queue.indexCount());
            assertEquals("sizing", reader.readText());
        }
    }

    private static SingleChronicleQueue sizedQueue(Path dir) {
        return SingleChronicleQueueBuilder.binary(dir.toFile()).rollCycle(LargeRollCycles.HUGE_DAILY)
                .blockSize(1L << 20).indexCount(32_768).build();
    }

    @Test
    void syncModeUsesTheBytesDefaultUntilOverridden() {
        SingleChronicleQueueBuilder builder = SingleChronicleQueueBuilder.builder();
        assertEquals(SyncMode.valueOf(System.getProperty("mappedFile.defaultSyncMode", "ASYNC")), MappedFile.DEFAULT_SYNC_MODE);
        assertEquals(MappedFile.DEFAULT_SYNC_MODE, builder.syncMode());
        assertEquals(SyncMode.SYNC, builder.syncMode(SyncMode.SYNC).syncMode());
    }

    @Test
    void capacityCapsBothTheDefaultAndAnExplicitRequest() {
        SingleChronicleQueueBuilder builder = SingleChronicleQueueBuilder.builder().indexCount(8).blockSize(16L << 20);
        assertEquals(2L << 20, builder.bufferCapacity());
        builder.blockSize(4L << 20);
        assertEquals(1L << 20, builder.bufferCapacity());
        builder.bufferCapacity(3L << 20);
        assertEquals(1L << 20, builder.bufferCapacity());
        builder.bufferCapacity(8192);
        assertEquals(8192, builder.bufferCapacity());
    }
}
