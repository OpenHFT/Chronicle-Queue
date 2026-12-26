/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.bytes.Bytes;
import net.openhft.chronicle.core.io.BackgroundResourceReleaser;
import net.openhft.chronicle.core.time.SetTimeProvider;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.RollCycles;
import net.openhft.chronicle.wire.DocumentContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class StrictExactIndexWriteTest {

    private static final long DAY_MS = TimeUnit.DAYS.toMillis(1);
    private static final long START_MS = 1_700_000_000_000L - (1_700_000_000_000L % DAY_MS) + 1000;

    @TempDir
    Path tmp;

    @AfterEach
    void releaseMappingsBeforeTemporaryDirectoryCleanup() {
        // JUnit deletes @TempDir after this callback. Closed queues can still have deferred unmaps.
        BackgroundResourceReleaser.releasePendingResources();
    }

    private static SingleChronicleQueue open(File dir, SetTimeProvider time) {
        return SingleChronicleQueueBuilder.binary(dir).testBlockSize().rollCycle(RollCycles.FAST_DAILY).timeProvider(time).build();
    }

    private static Bytes<byte[]> bytes(String s) {
        return Bytes.wrapForRead(s.getBytes(StandardCharsets.ISO_8859_1));
    }

    private static List<String> readAll(File dir, SetTimeProvider time) {
        final List<String> out = new ArrayList<>();
        try (SingleChronicleQueue q = open(dir, time); ExcerptTailer t = q.createTailer()) {
            for (; ; ) {
                try (DocumentContext dc = t.readingDocument()) {
                    if (!dc.isPresent())
                        break;
                    out.add(dc.wire().bytes().toString());
                }
            }
        }
        return out;
    }

    @Test
    void strictWriteIsIdempotentForIdenticalBytesAndRejectsDivergence() {
        final File dir = tmp.resolve("strict").toFile();
        final SetTimeProvider time = new SetTimeProvider(START_MS);
        try (SingleChronicleQueue q = open(dir, time); InternalAppender appender = (InternalAppender) q.createAppender()) {
            final long base = q.rollCycle().toIndex(q.cycle(), 0);
            appender.writeBytesStrict(base, bytes("record-0"));
            appender.writeBytesStrict(base + 1, bytes("record-1"));
            final Bytes<byte[]> retry = bytes("xxrecord-1");
            retry.readPosition(2);
            appender.writeBytesStrict(base + 1, retry);
            assertEquals(2, retry.readPosition());

            final DivergentQueueIndexException sameLen = assertThrows(DivergentQueueIndexException.class,
                    () -> appender.writeBytesStrict(base + 1, bytes("record-X")));
            assertEquals(base + 1, sameLen.index());
            assertEquals(8, sameLen.existingLength());
            assertEquals(8, sameLen.suppliedLength());
            assertTrue(sameLen.getMessage().contains("same length, different bytes"));
            assertFalse(sameLen.getMessage().contains("record"), "payload must never be rendered into diagnostics");

            final DivergentQueueIndexException lenMismatch = assertThrows(DivergentQueueIndexException.class,
                    () -> appender.writeBytesStrict(base, bytes("record-0-longer")));
            assertEquals(15, lenMismatch.suppliedLength());
            assertTrue(lenMismatch.getMessage().contains("length mismatch"));

            assertThrows(IllegalIndexException.class, () -> appender.writeBytesStrict(base + 5, bytes("gap")));
            appender.writeBytesStrict(base + 2, bytes("record-2"));
        }
        assertEquals(Arrays.asList("record-0", "record-1", "record-2"), readAll(dir, time));
    }

    @Test
    void retryFromAnEarlierRollDoesNotMoveTheWriter() {
        final File dir = tmp.resolve("rolled").toFile();
        final SetTimeProvider time = new SetTimeProvider(START_MS);
        try (SingleChronicleQueue q = open(dir, time); StoreAppender appender = (StoreAppender) q.createAppender()) {
            final long first = q.rollCycle().toIndex(q.cycle(), 0);
            appender.writeBytesStrict(first, bytes("old"));
            time.advanceMillis(DAY_MS);
            final long next = q.rollCycle().toIndex(q.cycle(), 0);
            appender.writeBytesStrict(next, bytes("new"));
            appender.writeBytesStrict(first, bytes("old"));
            assertEquals(q.cycle(), appender.cycle());
            assertThrows(DivergentQueueIndexException.class, () -> appender.writeBytesStrict(first, bytes("bad")));
            assertEquals(q.cycle(), appender.cycle());
            appender.writeBytesStrict(next + 1, bytes("last"));
        }
        assertEquals(Arrays.asList("old", "new", "last"), readAll(dir, time));
    }

    @Test
    void ordinaryRetryKeepsTheOriginalBytes() {
        final File dir = tmp.resolve("non-strict").toFile();
        final SetTimeProvider time = new SetTimeProvider(START_MS);
        try (SingleChronicleQueue q = open(dir, time); InternalAppender appender = (InternalAppender) q.createAppender()) {
            final long base = q.rollCycle().toIndex(q.cycle(), 0);
            appender.writeBytes(base, bytes("original"));
            appender.writeBytes(base, bytes("modified"));
        }
        assertEquals(Arrays.asList("original"), readAll(dir, time));
    }

    @Test
    void writeBytesInternalStrictWorksUnderHeldWriteLockAndReportsUnverifiableState() {
        final File dir = tmp.resolve("internal-strict").toFile();
        final SetTimeProvider time = new SetTimeProvider(START_MS);
        try (SingleChronicleQueue q = open(dir, time); StoreAppender appender = (StoreAppender) q.createAppender()) {
            final long base = q.rollCycle().toIndex(q.cycle(), 0);
            q.writeLock().lock();
            try {
                appender.writeBytesInternalStrict(base, bytes("first"));
                appender.writeBytesInternalStrict(base, bytes("first"));
                assertThrows(DivergentQueueIndexException.class,
                        () -> appender.writeBytesInternalStrict(base, bytes("other")));
            } finally {
                q.writeLock().unlock();
            }
        }
        final DivergentQueueIndexException unverifiable = new DivergentQueueIndexException(
                null, 0x10L, -1L, 12L, "unverifiable(END_OF_FILE)");
        assertEquals("", unverifiable.queuePath());
        assertTrue(unverifiable.getMessage().contains("existing state=unverifiable(END_OF_FILE)"));
        assertFalse(unverifiable.getMessage().contains("length mismatch"));
    }
}
