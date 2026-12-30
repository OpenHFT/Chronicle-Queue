/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.internal.reader;

import net.openhft.chronicle.core.io.BackgroundResourceReleaser;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.impl.single.SingleChronicleQueueBuilder;
import net.openhft.chronicle.queue.reader.ChronicleReader;
import net.openhft.chronicle.wire.DocumentContext;
import net.openhft.chronicle.wire.WireType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class QueueRenderedJsonTest {
    @TempDir
    Path directory;

    @AfterEach
    void releaseQueueMappings() {
        // JUnit deletes the temporary directory immediately after this callback.
        BackgroundResourceReleaser.releasePendingResources();
    }

    private static final String TEXT = "Zo\u00eb \u65e5\u672c";

    private void write(String... messages) {
        try (ChronicleQueue queue = SingleChronicleQueueBuilder.binary(directory).blockSize(512 * 1024).build()) {
            Say writer = queue.methodWriter(Say.class);
            for (String message : messages)
                writer.say(message);
        }
    }

    private List<String> read(WireType type, String methodInterface) {
        List<String> messages = new ArrayList<>();
        ChronicleReader reader = new ChronicleReader().withBasePath(directory).withWireType(type)
                .suppressDisplayIndex().withMessageSink(messages::add);
        if (methodInterface != null)
            reader.asMethodReader(methodInterface);
        reader.execute();
        return messages;
    }

    @Test
    void rendersJsonOutputForTwoRecords() {
        write(TEXT, "next");
        for (WireType type : Arrays.asList(WireType.JSON, WireType.JSON_ONLY, WireType.JSONL)) {
            assertEquals(Arrays.asList("\"say\":\"" + TEXT + "\"", "\"say\":\"next\""), read(type, null), type.name());
        }
    }

    @Test
    void rendersDummyMethodReaderOutput() {
        write(TEXT);
        assertEquals(Collections.singletonList("\"say\":\"" + TEXT + "\""), read(WireType.JSON_ONLY, ""));
    }

    @Test
    void rendersTypedMethodReaderOutput() {
        write(TEXT);
        assertEquals(Collections.singletonList("{\"say\":\"" + TEXT + "\"}"), read(WireType.JSON_ONLY, Say.class.getName()));
    }

    @Test
    void preservesRawSingleByteRecords() {
        String raw = "note: caf\u00e9\n";
        try (ChronicleQueue queue = SingleChronicleQueueBuilder.binary(directory).testBlockSize().build();
             ExcerptAppender appender = queue.createAppender();
             DocumentContext document = appender.writingDocument()) {
            document.wire().bytes().write(raw.getBytes(StandardCharsets.ISO_8859_1));
        }
        assertEquals(Collections.singletonList(raw), read(WireType.JSON_ONLY, null));
    }

    @Test
    void rendersTheFullRecordAcrossTheDiagnosticLimit() {
        char[] chars = new char[132 * 1024];
        Arrays.fill(chars, 'q');
        String message = new String(chars) + TEXT;
        write(message);
        assertEquals(Collections.singletonList("\"say\":\"" + message + "\""), read(WireType.JSON_ONLY, null));
    }

    @Test
    void preservesTheEndOfALargeAsciiRecord() {
        char[] chars = new char[132 * 1024];
        Arrays.fill(chars, 'q');
        String message = new String(chars) + "-last";
        write(message);
        assertEquals(Collections.singletonList("\"say\":\"" + message + "\""), read(WireType.JSON_ONLY, null));
    }
}
