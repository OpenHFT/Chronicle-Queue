/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.bytes.Bytes;
import net.openhft.chronicle.core.io.IOTools;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.QueueTestCommon;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;

import static org.junit.Assert.assertEquals;

public class InternalAppenderTest extends QueueTestCommon {

    @Test
    public void writesCanContinueAfterAConflictUnderHeldWriteLock() {
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(getTmpDir()).testBlockSize().build();
             StoreAppender appender = (StoreAppender) queue.createAppender()) {
            long index = queue.rollCycle().toIndex(queue.cycle(), 0);
            queue.writeLock().lock();
            try {
                appender.writeBytesInternal(index, Bytes.from("first"));
                appender.writeBytesInternal(index, Bytes.from("first"));
                expectException("index=0x" + Long.toHexString(index) + ", existing length=5, supplied length=7");
                Bytes<?> conflict = Bytes.from("xxchanged").readPosition(2);
                appender.writeBytesInternal(index, conflict);
                assertEquals(2, conflict.readPosition());
                appender.writeBytesInternal(index + 1, Bytes.from("second"));
            } finally {
                queue.writeLock().unlock();
            }
            assertEquals(2, queue.entryCount());
        }
    }

    @Test
    public void replicationTest() throws Exception {
        final File file = Files.createTempDirectory("queue").toFile();
        try (final SingleChronicleQueue queue =
                     SingleChronicleQueueBuilder.single(file).build();
             final InternalAppender appender = (InternalAppender) queue.createAppender()) {
            final long index = queue.rollCycle().toIndex(queue.cycle(), 0);

            // First, we "replicate" a message, using the InternalAppender
            // interface because we need to preserve index numbers.
            appender.writeBytes(index, Bytes.from("Replicated"));

            // Next, a message is written locally by another app (usually a different process).
            try (final SingleChronicleQueue app = SingleChronicleQueueBuilder.single(file).build();
                 final ExcerptAppender appAppender = app.createAppender()) {
                appAppender.writeBytes(Bytes.from("Written locally"));
            }

            // The other app exits, and at some point later we need to start replicating again.

            appender.writeBytes(index + 2, Bytes.from("Replicated 2"));

            // We should have three messages in our queue.
            assertEquals(3, queue.entryCount());

        } finally {
            IOTools.deleteDirWithFiles(file);
        }
    }
}
