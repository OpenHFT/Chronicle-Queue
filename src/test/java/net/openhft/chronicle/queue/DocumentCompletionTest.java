/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue;

import net.openhft.chronicle.core.io.IOTools;
import net.openhft.chronicle.queue.impl.single.SingleChronicleQueue;
import net.openhft.chronicle.queue.impl.single.SingleChronicleQueueBuilder;
import net.openhft.chronicle.wire.DocumentContext;
import org.junit.Test;

import java.io.File;

import static org.junit.Assert.*;

public class DocumentCompletionTest extends QueueTestCommon {
    @Test
    public void innerRollbackDiscardsWholeDocumentAndReleasesWriter() {
        File dir = getTmpDir();
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(dir).build();
             ExcerptAppender writer = queue.createAppender();
             ExcerptTailer reader = queue.createTailer()) {
            for (boolean rollback : new boolean[]{true, false}) {
                try (DocumentContext outer = writer.writingDocument()) {
                    outer.wire().write("id").int32(17);
                    try (DocumentContext inner = writer.writingDocument()) {
                        inner.wire().write("amount").int32(25);
                        if (rollback)
                            inner.rollbackOnClose();
                    }
                    try (DocumentContext attempt = reader.readingDocument()) {
                        assertFalse(attempt.isPresent());
                    }
                }
                try (DocumentContext observed = reader.readingDocument()) {
                    assertEquals(!rollback, observed.isPresent());
                    if (observed.isPresent()) {
                        assertEquals(17, observed.wire().read("id").int32());
                        assertEquals(25, observed.wire().read("amount").int32());
                    }
                }
            }
            writer.writeText("next");
            assertEquals("next", reader.readText());
            assertNull(reader.readText());
        } finally {
            IOTools.deleteDirWithFiles(dir);
        }
    }

    @Test
    public void namedCursorReplaysAbandonedReadAndSkipsMetadataExactlyOnce() {
        File dir = getTmpDir();
        try {
            try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(dir).build();
                 ExcerptAppender writer = queue.createAppender()) {
                writer.writeText("A");
                try (DocumentContext meta = writer.writingDocument(true)) {
                    meta.wire().write("note").text("not an order");
                }
                writer.writeText("B");
                writer.writeText("C");
                try (ExcerptTailer reader = queue.createTailer("replicated:orders")) {
                    try (DocumentContext first = reader.readingDocument()) {
                        assertTrue(first.isPresent());
                        assertEquals("A", first.wire().getValueIn().text());
                        first.rollbackOnClose();
                    }
                    assertEquals("A", reader.readText());
                    long next = reader.index();
                    try (DocumentContext meta = reader.readingDocument(true)) {
                        assertTrue(meta.isPresent());
                        assertTrue(meta.isMetaData());
                    }
                    assertEquals(next, reader.index());
                    try (DocumentContext second = reader.readingDocument()) {
                        assertEquals(next, second.index());
                        assertEquals("B", second.wire().getValueIn().text());
                        second.rollbackOnClose();
                    }
                }
            }
            try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(dir).build();
                 ExcerptTailer reader = queue.createTailer("replicated:orders")) {
                assertEquals("B", reader.readText());
                assertEquals("C", reader.readText());
                assertNull(reader.readText());
            }
        } finally {
            IOTools.deleteDirWithFiles(dir);
        }
    }
}
