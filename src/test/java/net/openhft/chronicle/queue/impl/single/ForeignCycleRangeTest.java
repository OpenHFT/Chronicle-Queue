/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.temporal.UnsupportedTemporalTypeException;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.ToIntFunction;

import static org.junit.jupiter.api.Assertions.*;

class ForeignCycleRangeTest {
    @TempDir Path directory;

    private int[] range(ToIntFunction<String> parser, Set<String> warned) {
        return TableDirectoryListing.cycleRange(directory.toFile(), directory.toFile().list(), parser, warned);
    }

    @Test
    void onlyTheEndsOfALargeDirectoryNeedParsing() throws Exception {
        for (int n = 10; n <= 209; n++)
            Files.createFile(directory.resolve(String.format(Locale.ROOT, "%03d.cq4", n)));
        AtomicInteger calls = new AtomicInteger();
        ToIntFunction<String> parser = name -> {
            calls.incrementAndGet();
            return Integer.parseInt(name.substring(0, name.indexOf('.')));
        };
        Set<String> warned = new HashSet<>();
        assertArrayEquals(new int[]{10, 209}, range(parser, warned));
        assertEquals(2, calls.get());
        Files.createFile(directory.resolve("000-backup.cq4"));
        Files.createFile(directory.resolve("999-backup.cq4"));
        Files.createDirectory(directory.resolve("000-dir.cq4"));
        calls.set(0);
        assertArrayEquals(new int[]{10, 209}, range(parser, warned));
        assertEquals(4, calls.get());
        assertEquals(2, warned.size());
    }

    @Test
    void realFormatterConfigurationFailuresAreReported() throws Exception {
        Files.createFile(directory.resolve("2026W49.cq4"));
        UnsupportedTemporalTypeException cause = new UnsupportedTemporalTypeException("EpochDay");
        UnsupportedTemporalTypeException thrown = assertThrows(UnsupportedTemporalTypeException.class,
                () -> range(name -> { throw cause; }, new HashSet<>()));
        assertSame(cause, thrown);
    }

    @Test
    void reachingTheWarningLimitPreservesTheNamesAlreadyReported() {
        Set<String> warned = new HashSet<>();
        for (int i = 0; i < 256; i++)
            warned.add("already-" + i);
        TableDirectoryListing.skipForeignFile(directory.toFile(), "later.cq4", warned, new NumberFormatException());
        assertEquals(256, warned.size());
        assertTrue(warned.contains("already-0"));
        assertFalse(warned.contains("later.cq4"));
    }
}
