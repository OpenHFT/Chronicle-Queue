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
import java.util.Arrays;

import static org.junit.Assert.*;

/**
 * The longest key a table store accepts after its first record is 248 bytes, and callers which
 * store their own names as keys depend on it. The reservation made for a new record has to cover
 * the key and the 8 bytes of its value, as mapped bytes refuse a write which ends past the limit.
 */
public class SingleTableStoreLongKeyTest extends QueueTestCommon {
    private static final int LONGEST_KEY = 248;

    private static String keyOfLength(int length) {
        char[] chars = new char[length];
        Arrays.fill(chars, 'k');
        return new String(chars);
    }

    @Test
    public void longestKeyIsStoredWhereverItsRecordStarts() {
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
                try (LongValue value = table.acquireValueFor(keyOfLength(LONGEST_KEY), 42)) {
                    assertEquals(42, value.getValue());
                }
            }
            BackgroundResourceReleaser.releasePendingResources();
            try (TableStore<Metadata.NoMeta> table = SingleTableBuilder.binary(file, Metadata.NoMeta.INSTANCE).build();
                 LongValue value = table.acquireValueFor(keyOfLength(LONGEST_KEY), -1)) {
                assertEquals("earlier key length " + earlier, 42, value.getValue());
            }
            BackgroundResourceReleaser.releasePendingResources();
        }
    }

    @Test
    public void longerKeyIsRefused() {
        File dir = getTmpDir();
        assertTrue(dir.mkdirs());
        File file = new File(dir, "too-long.cq4t");
        try (TableStore<Metadata.NoMeta> table = SingleTableBuilder.binary(file, Metadata.NoMeta.INSTANCE).build()) {
            try (LongValue value = table.acquireValueFor("earlier", 1)) {
                assertEquals(1, value.getValue());
            }
            assertThrows(RuntimeException.class, () -> table.acquireValueFor(keyOfLength(LONGEST_KEY + 1), 42));
        }
    }
}
