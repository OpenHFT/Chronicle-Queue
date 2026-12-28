/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.core.OS;
import net.openhft.chronicle.core.io.IOTools;
import net.openhft.chronicle.core.util.Time;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.DirectoryUtils;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.wire.DocumentContext;
import org.junit.Test;

import java.io.File;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

public class RestartableTailerTest extends QueueTestCommon {
    @Test
    public void rolledBackNamedReadCanBeRepeatedAfterReopen() {
        File dir = DirectoryUtils.tempDir("named-tailer-rollback");
        try {
            try (ChronicleQueue queue = SingleChronicleQueueBuilder.binary(dir).build();
                 ExcerptAppender appender = queue.createAppender();
                 ExcerptTailer tailer = queue.createTailer("reader")) {
                appender.writeDocument(w -> w.write("id").int32(17));
                appender.writeDocument(w -> w.write("id").int32(23));
                try (DocumentContext dc = tailer.readingDocument()) {
                    assertEquals(17, dc.wire().read("id").int32());
                    dc.rollbackOnClose();
                }
            }
            try (ChronicleQueue queue = SingleChronicleQueueBuilder.binary(dir).build();
                 ExcerptTailer tailer = queue.createTailer("reader")) {
                try (DocumentContext dc = tailer.readingDocument()) {
                    assertEquals(17, dc.wire().read("id").int32());
                }
            }
            try (ChronicleQueue queue = SingleChronicleQueueBuilder.binary(dir).build();
                 ExcerptTailer tailer = queue.createTailer("reader");
                 DocumentContext dc = tailer.readingDocument()) {
                assertEquals(23, dc.wire().read("id").int32());
            }
        } finally {
            IOTools.deleteDirWithFiles(dir);
        }
    }

    @Test
    public void restartable() {
        String tmp = OS.getTarget() + "/restartable-" + Time.uniqueId();
        try (ChronicleQueue cq = SingleChronicleQueueBuilder.binary(tmp).build();
             final ExcerptAppender excerptAppender = cq.createAppender()) {
            for (int i = 0; i < 7; i++) {
                excerptAppender.writeText("test " + i);
            }
        }

        try (ChronicleQueue cq = SingleChronicleQueueBuilder.binary(tmp).build();
             ExcerptTailer atailer = cq.createTailer("a")) {
            assertEquals("test 0", atailer.readText());
            assertEquals("test 1", atailer.readText());
            assertEquals("test 2", atailer.readText());

            try (ExcerptTailer btailer = cq.createTailer("b")) {
                assertEquals("test 0", btailer.readText());
            }
        }

        try (ChronicleQueue cq = SingleChronicleQueueBuilder.binary(tmp).build();
             ExcerptTailer atailer = cq.createTailer("a")) {
            assertEquals("test 3", atailer.readText());
            assertEquals("test 4", atailer.readText());
            assertEquals("test 5", atailer.readText());

            try (ExcerptTailer btailer = cq.createTailer("b")) {
                assertEquals("test 1", btailer.readText());
            }
        }

        try (ChronicleQueue cq = SingleChronicleQueueBuilder.binary(tmp).build();
             ExcerptTailer atailer = cq.createTailer("a")) {
            assertEquals("test 6", atailer.readText());
            assertNull(atailer.readText());

            try (ExcerptTailer btailer = cq.createTailer("b")) {
                assertEquals("test 2", btailer.readText());
            }
        }

        try (ChronicleQueue cq = SingleChronicleQueueBuilder.binary(tmp).build();
             ExcerptTailer atailer = cq.createTailer("a")) {
            assertNull(atailer.readText());

            try (ExcerptTailer btailer = cq.createTailer("b")) {
                assertEquals("test 3", btailer.readText());
            }
        } finally {
            IOTools.deleteDirWithFiles(tmp);
        }
    }
}
