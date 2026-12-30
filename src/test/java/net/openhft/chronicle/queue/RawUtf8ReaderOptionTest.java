/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue;

import net.openhft.chronicle.core.io.BackgroundResourceReleaser;
import net.openhft.chronicle.queue.impl.single.SingleChronicleQueue;
import net.openhft.chronicle.queue.impl.single.SingleChronicleQueueBuilder;
import net.openhft.chronicle.queue.reader.ChronicleReader;
import net.openhft.chronicle.wire.DocumentContext;
import org.apache.commons.cli.DefaultParser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class RawUtf8ReaderOptionTest {
    @TempDir Path directory;

    @AfterEach
    void releaseQueueMappings() {
        // JUnit deletes the temporary directory immediately after this callback.
        BackgroundResourceReleaser.releasePendingResources();
    }

    private void write(Charset charset, String... messages) {
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(directory.toFile()).testBlockSize().build();
             ExcerptAppender appender = queue.createAppender()) {
            for (String message : messages) {
                try (DocumentContext doc = appender.writingDocument()) {
                    doc.wire().bytes().write(message.getBytes(charset));
                }
            }
        }
    }

    private List<String> read(String... args) throws Exception {
        ChronicleReaderMain main = new ChronicleReaderMain();
        List<String> command = new ArrayList<>(Arrays.asList("-d", directory.toString(), "-s"));
        command.addAll(Arrays.asList(args));
        ChronicleReader reader = new ChronicleReader();
        main.configureReader(reader, new DefaultParser().parse(main.options(), command.toArray(new String[0])));
        List<String> result = new ArrayList<>();
        reader.withMessageSink(result::add).execute();
        return result;
    }

    @Test
    void defaultRetainsLatin1AndTheFollowingEntry() throws Exception {
        write(StandardCharsets.ISO_8859_1, "note: caf\u00e9", "next");
        assertEquals(Arrays.asList("note: caf\u00e9", "next"), read());
    }

    @Test
    void rawUtf8DecodesAsciiAndNonAsciiLeadingRecords() throws Exception {
        write(StandardCharsets.UTF_8, "note: caf\u00e9", "\u65e5\u672c", "next");
        assertEquals(Arrays.asList("note: caf\u00e9", "\u65e5\u672c", "next"), read("--raw-utf8"));
    }

    @Test
    void rejectsCombiningRawUtf8WithMethodReader() {
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> read("--raw-utf8", "-r", "null"));
        assertTrue(error.getMessage().contains("--raw-utf8"), error.getMessage());
        assertTrue(error.getMessage().contains("--as-method-reader"), error.getMessage());
    }
}
