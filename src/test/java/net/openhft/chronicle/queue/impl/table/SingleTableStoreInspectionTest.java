/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.table;

import net.openhft.chronicle.bytes.Byteable;
import net.openhft.chronicle.bytes.MappedBytes;
import net.openhft.chronicle.core.OS;
import net.openhft.chronicle.core.io.BackgroundResourceReleaser;
import net.openhft.chronicle.core.values.LongValue;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.impl.TableStore;
import net.openhft.chronicle.wire.Wire;
import net.openhft.chronicle.wire.WireType;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.util.HashSet;
import java.util.Set;

import static org.junit.Assert.*;

public class SingleTableStoreInspectionTest extends QueueTestCommon {
    @Test
    public void missingLookupAndCaseInsensitiveBindingDoNotChangeMetadata() throws Exception {
        File file = newTableFile("lookup.cq4t");
        try (TableStore<Metadata.NoMeta> table = SingleTableBuilder.binary(file, Metadata.NoMeta.INSTANCE).build()) {
            try (LongValue value = table.acquireValueFor("Existing", 42)) {
                assertEquals(42, value.getValue());
            }
            byte[] before = Files.readAllBytes(file.toPath());
            assertNull(table.getValueFor("missing"));
            try (LongValue value = table.getValueFor("EXISTING")) {
                assertEquals(42, value.getValue());
            }
            assertArrayEquals(before, Files.readAllBytes(file.toPath()));
        }
        try (TableStore<Metadata.NoMeta> table =
                     SingleTableBuilder.binary(file, Metadata.NoMeta.INSTANCE).readOnly(true).build()) {
            byte[] before = Files.readAllBytes(file.toPath());
            assertNull(table.getValueFor("missing"));
            try (LongValue value = table.getValueFor("existing")) {
                assertEquals(42, value.getValue());
            }
            assertArrayEquals(before, Files.readAllBytes(file.toPath()));
        }
    }

    @Test
    public void tableReportsActualMappingMode() throws Exception {
        File file = newTableFile("mode.cq4t");
        try (TableStore<?> store = SingleTableBuilder.binary(file, Metadata.NoMeta.INSTANCE).build();
             LongValue value = store.acquireValueFor("sample", 42)) {
            assertFalse(store.readOnly());
            assertEquals(42L, value.getValue());
        }
        BackgroundResourceReleaser.releasePendingResources();
        byte[] before = Files.readAllBytes(file.toPath());
        try (TableStore<?> store = SingleTableBuilder.binary(file, Metadata.NoMeta.INSTANCE).readOnly(true).build()) {
            assertTrue("read-only mappings must select the non-writing lock path", store.readOnly());
        }
        BackgroundResourceReleaser.releasePendingResources();
        assertArrayEquals(before, Files.readAllBytes(file.toPath()));
    }

    @Test
    public void staleLimitAtPublishedHeaderDoesNotRewriteItsBinding() throws Exception {
        File file = newTableFile("published-boundary.cq4t");
        try (TableStore<Metadata.NoMeta> writer = SingleTableBuilder.binary(file, Metadata.NoMeta.INSTANCE).build()) {
            MappedBytes bytes = MappedBytes.mappedBytes(file, OS.SAFE_PAGE_SIZE, OS.SAFE_PAGE_SIZE, false);
            try (SingleTableStore<Metadata.NoMeta> reader =
                         new SingleTableStore<>(WireType.BINARY_LIGHT, bytes, Metadata.NoMeta.INSTANCE);
                 LongValue published = writer.doWithExclusiveLock(ts -> ts.acquireValueFor("published-heartbeat", 42))) {
                Wire wire = WireType.BINARY_LIGHT.apply(bytes);
                bytes.readPosition(0);
                bytes.readLimit(bytes.realCapacity());
                assertTrue(wire.readDataHeader());
                long recordStart = bytes.readPosition();
                int header = bytes.readVolatileInt(recordStart);
                assertTrue("the writer has published a complete record", header > 0);
                // Model a reader whose local bound predates the other store's publication.
                bytes.readPosition(0);
                bytes.writePosition(0);
                bytes.writeLimit(recordStart);
                bytes.readLimit(recordStart);
                try (LongValue found = reader.doWithExclusiveLock(ts -> ts.acquireValueFor("published-heartbeat", -1))) {
                    assertEquals(42, found.getValue());
                }
                assertEquals("lookup must preserve the published value", 42, published.getValue());
                bytes.writeLimit(bytes.capacity());
                bytes.readLimit(bytes.realCapacity());
                assertEquals("lookup must preserve the record header", header, bytes.readVolatileInt(recordStart));
            }
        }
    }

    @Test
    public void existingLookupRestoresCursorsAfterAnotherMappingGrows() throws Exception {
        File file = newTableFile("lookup-state.cq4t");
        try (TableStore<Metadata.NoMeta> writer = SingleTableBuilder.binary(file, Metadata.NoMeta.INSTANCE).build()) {
            MappedBytes bytes = MappedBytes.mappedBytes(file, OS.SAFE_PAGE_SIZE, OS.SAFE_PAGE_SIZE, false);
            try (SingleTableStore<Metadata.NoMeta> reader =
                         new SingleTableStore<>(WireType.BINARY_LIGHT, bytes, Metadata.NoMeta.INSTANCE)) {
                for (int i = 0; i < 2000; i++) {
                    try (LongValue value = writer.acquireValueFor("key-" + i, i)) {
                        assertEquals(i, value.getValue());
                    }
                }
                bytes.writePosition(256);
                bytes.writeLimit(256);
                bytes.readLimit(128);
                bytes.readPosition(16);
                long writePosition = bytes.writePosition();
                try (LongValue value = reader.acquireValueFor("key-1999", -1)) {
                    assertEquals(1999, value.getValue());
                }
                assertCursors(bytes, 16, 128, writePosition, 256);
            }
        }
    }

    @Test
    public void laterScanSeesEntriesAppendedByAnotherStore() throws Exception {
        File file = newTableFile("scan-guard.cq4t");
        try (TableStore<Metadata.NoMeta> writer = SingleTableBuilder.binary(file, Metadata.NoMeta.INSTANCE).build()) {
            try (LongValue initial = writer.acquireValueFor("initial-key", 1)) {
                assertEquals(1, initial.getValue());
            }

            MappedBytes scannerBytes = MappedBytes.mappedBytes(
                    file, OS.SAFE_PAGE_SIZE, OS.SAFE_PAGE_SIZE, false);
            scannerBytes.singleThreadedCheckDisabled(true);

            try (SingleTableStore<Metadata.NoMeta> scanner =
                         new SingleTableStore<>(WireType.BINARY_LIGHT, scannerBytes, Metadata.NoMeta.INSTANCE);
                 LongValue boundInitial = scanner.acquireValueFor("initial-key", -1)) {
                assertNotNull(boundInitial);
                final String latestKey = "later-key";
                final long latestOffset;
                try (LongValue value = writer.acquireValueFor(latestKey, 2)) {
                    assertEquals(2, value.getValue());
                    latestOffset = ((Byteable) value).offset();
                }
                assertTrue(latestOffset > 0);

                // Model a local limit captured while another store was still appending the entry.
                final long staleWriteLimit = latestOffset - 1;
                scannerBytes.writePosition(staleWriteLimit);
                scannerBytes.writeLimit(staleWriteLimit);
                final long originalReadPosition = scannerBytes.readPosition();
                final long originalReadLimit = scannerBytes.readLimit();

                Set<String> keys = new HashSet<>();
                scanner.forEachKey(keys, (result, key, value) -> {
                    result.add(key.toString());
                    value.int64();
                });
                assertTrue(keys.contains(latestKey));
                assertCursors(scannerBytes, originalReadPosition, originalReadLimit, staleWriteLimit, staleWriteLimit);
                assertEquals(1, boundInitial.getValue());

                RuntimeException failure = new IllegalStateException("callback failure");
                assertSame(failure, assertThrows(IllegalStateException.class,
                        () -> scanner.forEachKey(null, (ignored, key, value) -> {
                            throw failure;
                        })));
                assertCursors(scannerBytes, originalReadPosition, originalReadLimit, staleWriteLimit, staleWriteLimit);
                assertEquals(1, boundInitial.getValue());

                for (int i = 0; i < 2000; i++) {
                    try (LongValue value = writer.acquireValueFor("growth-key-" + i, i)) {
                        assertEquals(i, value.getValue());
                    }
                }
                keys.clear();
                scanner.forEachKey(keys, (result, key, value) -> {
                    result.add(key.toString());
                    value.int64();
                });
                assertEquals(2002, keys.size());
                assertCursors(scannerBytes, originalReadPosition, originalReadLimit, staleWriteLimit, staleWriteLimit);
                assertEquals(1, boundInitial.getValue());
            }
        }
    }

    private File newTableFile(String name) throws Exception {
        File dir = getTmpDir();
        Files.createDirectories(dir.toPath());
        return new File(dir, name);
    }

    private static void assertCursors(MappedBytes bytes, long readPos, long readLimit, long writePos, long writeLimit) {
        assertEquals(readPos, bytes.readPosition());
        assertEquals(readLimit, bytes.readLimit());
        assertEquals(writePos, bytes.writePosition());
        assertEquals(writeLimit, bytes.writeLimit());
    }
}
