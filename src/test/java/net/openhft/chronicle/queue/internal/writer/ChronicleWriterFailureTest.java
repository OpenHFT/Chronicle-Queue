/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.internal.writer;

import net.openhft.chronicle.bytes.MethodReader;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.wire.SelfDescribingMarshallable;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Arrays;

import static org.junit.Assert.*;

public class ChronicleWriterFailureTest extends QueueTestCommon {

    @Test
    public void failedWriteLeavesNoMessage() throws IOException {
        final File dir = getTmpDir();
        assertTrue(dir.mkdirs());
        final String typed = write(dir, "typed.yaml", "!" + Order.class.getName() + " { id: 1 }");
        // without a type the file is read as a Map, which can't be written using an interface
        final String untyped = write(dir, "untyped.yaml", "{ id: 2 }");

        final File queueDir = new File(dir, "queue");
        final ChronicleWriter chronicleWriter = new ChronicleWriter()
                .withBasePath(queueDir.toPath())
                .withMethodName("order")
                .withFiles(Arrays.asList(typed, untyped))
                .asMethodWriter(Orders.class.getName());
        assertThrows(ClassCastException.class, chronicleWriter::execute);

        final StringBuilder ids = new StringBuilder();
        try (ChronicleQueue queue = ChronicleQueue.singleBuilder(queueDir).build();
             ExcerptTailer tailer = queue.createTailer()) {
            final MethodReader reader = tailer.methodReader((Orders) order -> ids.append(order.id).append(' '));
            while (reader.readOne()) {
                // keep reading
            }
        }
        assertEquals("1 ", ids.toString());
    }

    private static String write(File dir, String name, String text) throws IOException {
        final File file = new File(dir, name);
        Files.write(file.toPath(), text.getBytes(StandardCharsets.UTF_8));
        return file.getPath();
    }

    public interface Orders {
        void order(Order order);
    }

    public static class Order extends SelfDescribingMarshallable {
        private int id;
    }
}
