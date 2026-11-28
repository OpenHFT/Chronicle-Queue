/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.table;

import net.openhft.chronicle.bytes.MappedBytes;
import net.openhft.chronicle.core.OS;
import net.openhft.chronicle.core.io.BackgroundResourceReleaser;
import net.openhft.chronicle.core.io.IORuntimeException;
import net.openhft.chronicle.core.values.LongValue;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.impl.TableStore;
import net.openhft.chronicle.wire.WireIn;
import net.openhft.chronicle.wire.WireOut;
import net.openhft.chronicle.wire.Wires;
import org.junit.Test;

import java.io.File;
import java.io.RandomAccessFile;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.Assert.*;

public class SingleTableBuilderPublicationTest extends QueueTestCommon {
    @Test
    public void readOnlyWaitsForZeroHeaderPublication() throws Exception {
        awaitPublication(0);
    }

    @Test
    public void readOnlyWaitsForIncompleteHeaderPublication() throws Exception {
        awaitPublication(Wires.NOT_COMPLETE);
    }

    private void awaitPublication(int unpublishedHeader) throws Exception {
        File file = tableFile("publication.cq4t");
        try (TableStore<Metadata.NoMeta> store = SingleTableBuilder.binary(file, Metadata.NoMeta.INSTANCE).build();
             LongValue value = store.acquireValueFor("value")) {
            value.setValue(42);
        }
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (MappedBytes publisher = MappedBytes.mappedBytes(file, OS.SAFE_PAGE_SIZE, OS.SAFE_PAGE_SIZE)) {
            int readyHeader = publisher.readVolatileInt(0);
            publisher.writeVolatileInt(0, unpublishedHeader);
            CountDownLatch started = new CountDownLatch(1);
            Future<Long> reader = executor.submit(() -> {
                started.countDown();
                try (TableStore<Metadata.NoMeta> store = SingleTableBuilder.binary(file, Metadata.NoMeta.INSTANCE)
                        .readOnly(true).build();
                     LongValue value = store.acquireValueFor("value")) {
                    return value.getValue();
                }
            });
            try {
                assertTrue("Reader did not start", started.await(5, TimeUnit.SECONDS));
                try {
                    reader.get(200, TimeUnit.MILLISECONDS);
                    fail("Reader returned before the first header was published");
                } catch (TimeoutException expected) {
                    // The reader must wait without holding the lock needed by the publisher.
                }
                SingleTableStore.doWithExclusiveLock(file, ignored -> {
                    publisher.writeVolatileInt(0, readyHeader);
                    return null;
                }, () -> null);
                assertEquals(42L, (long) reader.get(5, TimeUnit.SECONDS));
            } finally {
                publisher.writeVolatileInt(0, readyHeader);
            }
        } finally {
            executor.shutdown();
            assertTrue("Reader did not terminate", executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    public void unpublishedHeaderTimesOutAndReleasesMapping() throws Exception {
        File file = tableFile("unpublished.cq4t");
        try (RandomAccessFile raf = new RandomAccessFile(file, "rw")) {
            raf.setLength(OS.SAFE_PAGE_SIZE * 2L);
        }
        try {
            SingleTableBuilder.binary(file, Metadata.NoMeta.INSTANCE).readOnly(true).build();
            fail("An unpublished header must not open");
        } catch (IORuntimeException expected) {
            assertTrue(expected.toString(), expected.getMessage().contains("not initialized yet"));
        }
        assertNoMappingsRemain();
    }

    @Test
    public void malformedHeaderReleasesMapping() throws Exception {
        File file = tableFile("malformed.cq4t");
        try (RandomAccessFile raf = new RandomAccessFile(file, "rw")) {
            raf.setLength(OS.SAFE_PAGE_SIZE * 2L);
            raf.writeInt(Integer.reverseBytes(1));
        }
        try {
            SingleTableBuilder.binary(file, Metadata.NoMeta.INSTANCE).readOnly(true).build();
            fail("A data header must not open as metadata");
        } catch (RuntimeException expected) {
            Throwable cause = expected;
            while (cause.getCause() != null)
                cause = cause.getCause();
            assertTrue(cause.toString(), cause.getMessage().contains("Unexpected magic number"));
        }
        assertNoMappingsRemain();
    }

    @Test
    public void metadataOverrideFailureClosesStore() {
        File file = tableFile("override.cq4t");
        try (TableStore<Metadata.NoMeta> store = SingleTableBuilder.binary(file, Metadata.NoMeta.INSTANCE).build()) {
            assertSame(Metadata.NoMeta.INSTANCE, store.metadata());
        }
        AssertionError failure = new AssertionError("metadata override failure");
        Metadata metadata = new Metadata() {
            @Override
            public <T extends Metadata> void overrideFrom(T existing) {
                throw failure;
            }

            @Override
            public void writeMarshallable(WireOut wire) {
                fail("Existing metadata must not be rewritten");
            }
        };
        try {
            SingleTableBuilder.binary(file, metadata).build();
            fail("Metadata override should fail");
        } catch (AssertionError expected) {
            assertSame(failure, expected);
        }
        assertNoMappingsRemain();
    }

    @Test
    public void metadataWriteFailureClosesStore() {
        File file = tableFile("write.cq4t");
        FailingMetadata metadata = new FailingMetadata();
        try {
            SingleTableBuilder.binary(file, metadata).build();
            fail("Metadata write should fail");
        } catch (IllegalStateException expected) {
            assertSame(metadata.failure, expected);
        }
        assertNoMappingsRemain();
    }

    private File tableFile(String name) {
        File directory = getTmpDir();
        assertTrue("Could not create " + directory, directory.mkdirs() || directory.isDirectory());
        return new File(directory, name);
    }

    private void assertNoMappingsRemain() {
        BackgroundResourceReleaser.releasePendingResources();
        assertReferencesReleased();
    }

    public static class FailingMetadata implements Metadata {
        final IllegalStateException failure = new IllegalStateException("metadata write failure");

        public FailingMetadata() {
        }

        public FailingMetadata(WireIn wire) {
            throw new AssertionError("Failed metadata must not be read");
        }

        @Override
        public void writeMarshallable(WireOut wire) {
            throw failure;
        }
    }
}
