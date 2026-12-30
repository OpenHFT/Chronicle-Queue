/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.table;

import net.openhft.chronicle.core.io.BackgroundResourceReleaser;
import net.openhft.chronicle.core.values.LongValue;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.impl.TableStore;
import org.junit.Test;

import java.io.File;
import java.nio.BufferOverflowException;
import java.nio.BufferUnderflowException;
import java.util.Arrays;

import static org.junit.Assert.*;

/**
 * A 248-byte key must fit at every record alignment. Whether the next byte fits depends
 * on the padding and how Bytes checks the end of the write.
 */
public class SingleTableStoreLongKeyTest extends QueueTestCommon {
    private static final int SUPPORTED_KEY_LENGTH = 248;

    private static String keyOfLength(int length) {
        char[] chars = new char[length];
        Arrays.fill(chars, 'k');
        return new String(chars);
    }

    @Test
    public void supportedKeyIsStoredWhereverItsRecordStarts() {
        File dir = getTmpDir();
        assertTrue(dir.mkdirs());
        // the earlier key moves the start of the record, and so the padding before its value
        for (int earlier = 1; earlier <= 8; earlier++) {
            File file = new File(dir, "longest-" + earlier + ".cq4t");
            String earlierKey = keyOfLength(earlier).replace('k', 'e');
            try (TableStore<Metadata.NoMeta> table = SingleTableBuilder.binary(file, Metadata.NoMeta.INSTANCE).build()) {
                try (LongValue value = table.acquireValueFor(earlierKey, 1)) {
                    assertEquals(1, value.getValue());
                }
                try (LongValue value = table.acquireValueFor(keyOfLength(SUPPORTED_KEY_LENGTH), 42)) {
                    assertEquals(42, value.getValue());
                }
            }
            BackgroundResourceReleaser.releasePendingResources();
            try (TableStore<Metadata.NoMeta> table = SingleTableBuilder.binary(file, Metadata.NoMeta.INSTANCE).build();
                 LongValue value = table.acquireValueFor(keyOfLength(SUPPORTED_KEY_LENGTH), -1)) {
                assertEquals("earlier key length " + earlier, 42, value.getValue());
            }
            BackgroundResourceReleaser.releasePendingResources();
        }
    }

    @Test
    public void keyLargerThanRecordReservationIsRefused() {
        File dir = getTmpDir();
        assertTrue(dir.mkdirs());
        File file = new File(dir, "too-long.cq4t");
        try (TableStore<Metadata.NoMeta> table = SingleTableBuilder.binary(file, Metadata.NoMeta.INSTANCE).build()) {
            try (LongValue value = table.acquireValueFor("earlier", 1)) {
                assertEquals(1, value.getValue());
            }
            // The key alone exceeds the entire reservation, irrespective of padding.
            String tooLong = keyOfLength(256 + Long.BYTES + 1);
            // If it is accepted unexpectedly, close the binding before the assertion fails.
            RuntimeException failure = assertThrows(RuntimeException.class,
                    () -> table.acquireValueFor(tooLong, 42).close());
            // Bytes can detect the limit while writing the key or when binding the value.
            assertTrue(failure.toString(), failure instanceof BufferOverflowException || failure instanceof BufferUnderflowException);
        }
    }
}
