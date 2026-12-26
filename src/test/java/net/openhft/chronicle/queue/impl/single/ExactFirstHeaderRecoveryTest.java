/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.bytes.Bytes;
import net.openhft.chronicle.bytes.MappedBytes;
import net.openhft.chronicle.core.io.BackgroundResourceReleaser;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.wire.Wires;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;

import static net.openhft.chronicle.queue.rollcycles.TestRollCycles.TEST_DAILY;
import static org.junit.Assert.*;

public class ExactFirstHeaderRecoveryTest extends QueueTestCommon {
    @Test
    public void exactAppendRecoversInterruptedFirstHeaderAfterRestart() throws IOException {
        File directory = getTmpDir();
        File interrupted = createInterruptedFirstHeader(directory);
        expectException("Renamed un-acquirable segment file to");
        Bytes<?> payload = Bytes.from("recovered");
        try (SingleChronicleQueue queue = open(directory);
             ExcerptAppender appender = queue.createAppender();
             ExcerptTailer tailer = queue.createTailer()) {
            ((InternalAppender) appender).writeBytes(TEST_DAILY.toIndex(1, 0), payload);
            assertEquals("earlier", tailer.readText());
            Bytes<?> read = Bytes.allocateElasticOnHeap();
            try {
                assertTrue(tailer.readBytes(read));
                assertEquals("recovered", read.toString());
            } finally {
                read.releaseLast();
            }
            assertTrue(interrupted.isFile());
            File[] discarded = directory.listFiles((dir, name) -> name.endsWith(".discard"));
            assertNotNull(discarded);
            assertEquals("Preserve the interrupted file for diagnosis", 1, discarded.length);
        } finally {
            payload.releaseLast();
        }
    }

    @Test
    public void exactGapDoesNotReinitialiseInterruptedFirstHeader() throws IOException {
        File directory = getTmpDir();
        File interrupted = createInterruptedFirstHeader(directory);
        byte[] before = Files.readAllBytes(interrupted.toPath());
        Bytes<?> payload = Bytes.from("must-not-write");
        try (SingleChronicleQueue queue = open(directory);
             ExcerptAppender appender = queue.createAppender()) {
            assertThrows(IllegalIndexException.class,
                    () -> ((InternalAppender) appender).writeBytes(TEST_DAILY.toIndex(1, 1), payload));
        } finally {
            payload.releaseLast();
        }
        assertArrayEquals(before, Files.readAllBytes(interrupted.toPath()));
        assertEquals(0, directory.listFiles((dir, name) -> name.endsWith(".discard")).length);
    }

    @Test
    public void exactAppendDoesNotRecreateDeletedPublishedCycle() throws IOException {
        File directory = getTmpDir();
        File interrupted = createInterruptedFirstHeader(directory);
        Files.delete(interrupted.toPath());
        Bytes<?> payload = Bytes.from("must-not-write");
        try {
            assertThrows(IllegalStateException.class, () -> {
                try (SingleChronicleQueue queue = open(directory);
                     ExcerptAppender appender = queue.createAppender()) {
                    ((InternalAppender) appender).writeBytes(TEST_DAILY.toIndex(1, 0), payload);
                }
            });
        } finally {
            payload.releaseLast();
        }
        assertFalse(interrupted.exists());
    }

    private File createInterruptedFirstHeader(File directory) {
        File interrupted;
        try (SingleChronicleQueue queue = open(directory)) {
            try (ExcerptAppender appender = queue.createAppender()) {
                appender.writeText("earlier");
            }
            SingleChronicleQueueStore store = queue.storeForCycle(1, queue.epoch(), true, null);
            MappedBytes bytes = store.bytes();
            interrupted = bytes.mappedFile().file();
            bytes.writeInt(0, Wires.NOT_COMPLETE);
            bytes.releaseLast();
            queue.closeStore(store);
        }
        BackgroundResourceReleaser.releasePendingResources();
        return interrupted;
    }

    private SingleChronicleQueue open(File directory) {
        return SingleChronicleQueueBuilder.binary(directory).testBlockSize()
                .rollCycle(TEST_DAILY).timeProvider(() -> 0).timeoutMS(100).build();
    }
}
