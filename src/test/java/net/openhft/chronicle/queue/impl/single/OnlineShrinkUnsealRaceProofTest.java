/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.bytes.MappedBytes;
import net.openhft.chronicle.bytes.MappedFile;
import net.openhft.chronicle.bytes.domestic.ReentrantFileLock;
import net.openhft.chronicle.bytes.internal.CanonicalPathUtil;
import net.openhft.chronicle.core.OS;
import net.openhft.chronicle.core.io.BackgroundResourceReleaser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.channels.FileLock;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OnlineShrinkUnsealRaceProofTest {
    @TempDir
    Path tmp;

    @Test
    void mmapUnsealerWithoutBytesFileLockLosesLiveTailToOnlineTruncate() throws Exception {
        File roll = tmp.resolve("roll.cq4").toFile();
        long endPos = 4096L;
        long truncateLen = OS.pageAlign(endPos) + OS.pageSize();
        long unsealedRecordPos = truncateLen + 128L;
        long magicPayload = 0x51554555455F3136L;

        try (MappedBytes writer = MappedBytes.mappedBytes(roll, 65536L)) {
            writer.writeLong(endPos - 8, 0x464f45c3c0000000L);
            writer.writePosition(endPos);

            MappedFile mf = writer.mappedFile();
            synchronized (CanonicalPathUtil.of(roll)) {
                try (FileLock lock = ReentrantFileLock.lock(roll, mf.raf().getChannel())) {
                    assertTrue(lock != null && lock.isValid());
                    assertEquals(0x464f45c3c0000000L, writer.readLong(endPos - 8));
                    writer.writeInt(endPos - 4, 0);
                    writer.writeLong(unsealedRecordPos, magicPayload);
                    assertEquals(magicPayload, writer.readLong(unsealedRecordPos));
                    if (OS.isWindows()) {
                        // Windows refuses to shorten an actively mapped file.
                        long size = mf.raf().length();
                        assertThrows(IOException.class, () -> mf.raf().getChannel().truncate(truncateLen));
                        assertEquals(size, mf.raf().length());
                        assertEquals(magicPayload, writer.readLong(unsealedRecordPos));
                        return;
                    }
                    mf.raf().getChannel().truncate(truncateLen);
                }
            }
        } finally {
            BackgroundResourceReleaser.releasePendingResources();
        }
        try (RandomAccessFile check = new RandomAccessFile(roll, "r")) {
            assertEquals(truncateLen, check.length());
        }
    }
}
