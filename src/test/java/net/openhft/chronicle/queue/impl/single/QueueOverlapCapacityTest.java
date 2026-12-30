/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.core.io.BackgroundResourceReleaser;
import net.openhft.chronicle.wire.Wires;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class QueueOverlapCapacityTest {
    @AfterEach
    void releaseQueueMappings() {
        // JUnit deletes the temporary directory immediately after this callback.
        BackgroundResourceReleaser.releasePendingResources();
    }

    @TempDir
    Path directory;

    @Test
    void overlapReachesItsCapAtFourGiB() {
        long gib = 1L << 30;
        for (long block : new long[]{2 * gib, 4 * gib, 8 * gib}) {
            try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(directory.resolve("b" + block).toFile())
                    .blockSize(block).build()) {
                assertEquals(Math.min(block / 4, gib), queue.overlapSize());
            }
        }
        assertEquals(gib - 1, Wires.toIntU30(gib - 1, "Document too large"));
        assertThrows(IllegalStateException.class, () -> Wires.toIntU30(gib, "Document too large"));
    }
}
