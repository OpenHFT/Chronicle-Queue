/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.impl.table.SingleTableStore;
import org.junit.Test;

import java.io.File;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class CachedMetadataBindingLockTest extends QueueTestCommon {
    @Test
    public void nestedMetadataWriteKeepsOtherProcessesExcluded() {
        assertNestedAccessKeepsOtherProcessesExcluded(false);
    }

    @Test
    public void nestedSharedReadInsideExclusiveLockKeepsOtherProcessesExcluded() {
        assertNestedAccessKeepsOtherProcessesExcluded(true);
    }

    private void assertNestedAccessKeepsOtherProcessesExcluded(boolean sharedNested) {
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(getTmpDir()).testBlockSize().build()) {
            queue.metaStore().doWithExclusiveLock(table -> {
                if (sharedNested) {
                    assertEquals("nested", SingleTableStore.doWithSharedLock(table.file(),
                            ignored -> "nested", () -> null));
                } else {
                    queue.tableStorePut("nested.writer", 17);
                }
                Process probe = null;
                try {
                    probe = new ProcessBuilder(new File(System.getProperty("java.home"), "bin/java").getPath(),
                            "-cp", System.getProperty("java.class.path"), LockProbe.class.getName(),
                            table.file().getAbsolutePath()).inheritIO().start();
                    assertTrue("Lock probe did not finish", probe.waitFor(10, TimeUnit.SECONDS));
                    assertEquals("Nested metadata access released the outer process lock", 0, probe.exitValue());
                } catch (Exception e) {
                    throw new AssertionError(e);
                } finally {
                    if (probe != null && probe.isAlive()) {
                        probe.destroyForcibly();
                        try {
                            assertTrue(probe.waitFor(5, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(e);
                        }
                    }
                }
                return null;
            });
        }
    }

    public static class LockProbe {
        public static void main(String[] args) throws Exception {
            try (FileChannel channel = FileChannel.open(Paths.get(args[0]), StandardOpenOption.WRITE);
                 FileLock lock = channel.tryLock(Long.MAX_VALUE - 1, 1, false)) {
                if (lock != null)
                    throw new AssertionError("Metadata writer lock is not held");
            }
        }
    }

    @Test
    public void metadataLockOwnerCanBindWhileAnotherThreadWaitsOnTheSameQueue() throws Exception {
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(getTmpDir()).testBlockSize().build()) {
            checkContendedBinding(queue, queue);
        }
    }

    @Test
    public void independentQueueWaitsForTheMetadataWriter() throws Exception {
        File directory = getTmpDir();
        try (SingleChronicleQueue first = SingleChronicleQueueBuilder.binary(directory).testBlockSize().build();
             SingleChronicleQueue second = SingleChronicleQueueBuilder.binary(directory).testBlockSize().build()) {
            checkContendedBinding(first, second);
        }
    }

    private static void checkContendedBinding(SingleChronicleQueue owner, SingleChronicleQueue waiter) throws Exception {
        ExecutorService worker = Executors.newSingleThreadExecutor();
        try {
            CountDownLatch started = new CountDownLatch(1);
            Future<?> pending = owner.metaStore().doWithExclusiveLock(table -> {
                Future<?> task = worker.submit(() -> {
                    started.countDown();
                    waiter.tableStorePut("second.writer", 29);
                });
                try {
                    assertTrue(started.await(5, TimeUnit.SECONDS));
                    assertThrows("The competing writer must respect the metadata file lock",
                            TimeoutException.class, () -> task.get(200, TimeUnit.MILLISECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
                // A waiter on the same queue must leave the binding cache available to the lock owner.
                owner.tableStorePut("first.writer", 17);
                return task;
            });
            pending.get(5, TimeUnit.SECONDS);
            assertEquals(17, waiter.tableStoreGet("first.writer"));
            assertEquals(29, owner.tableStoreGet("second.writer"));
            waiter.tableStorePut("second.writer", 31);
            assertEquals(31, owner.tableStoreGet("second.writer"));
        } finally {
            worker.shutdownNow();
            assertTrue(worker.awaitTermination(5, TimeUnit.SECONDS));
        }
    }
}
