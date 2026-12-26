/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.table;

import net.openhft.chronicle.testframework.process.JavaProcessBuilder;
import org.junit.Rule;
import org.junit.Test;
import org.junit.function.ThrowingRunnable;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.RandomAccessFile;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class SingleTableStoreCallbackFailureTest {
    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    @Test(timeout = 20_000)
    public void sharedCallbackFailureIsNotRetried() throws Exception {
        assertNotRetried(true);
    }

    @Test(timeout = 20_000)
    public void exclusiveCallbackFailureIsNotRetried() throws Exception {
        assertNotRetried(false);
    }

    @Test(timeout = 20_000)
    public void sharedSupplierFailureIsNotRetried() throws Exception {
        assertSupplierNotRetried(true);
    }

    @Test(timeout = 20_000)
    public void exclusiveSupplierFailureIsNotRetried() throws Exception {
        assertSupplierNotRetried(false);
    }

    private void assertNotRetried(boolean shared) throws Exception {
        File file = folder.newFile("metadata.cq4t");
        AtomicInteger calls = new AtomicInteger();
        OverlappingFileLockException failure = new OverlappingFileLockException();
        Function<Object, Object> callback = ignored -> {
            calls.incrementAndGet();
            throw failure;
        };
        ThrowingRunnable operation = shared
                ? () -> SingleTableStore.doWithSharedLock(file, callback, () -> null)
                : () -> SingleTableStore.doWithExclusiveLock(file, callback, () -> null);
        assertSame(failure, assertThrows(OverlappingFileLockException.class, operation));
        assertEquals("a callback may have performed non-repeatable work", 1, calls.get());
        assertEquals("released", SingleTableStore.doWithExclusiveLock(file, ignored -> "released", () -> null));
    }

    private void assertSupplierNotRetried(boolean shared) throws Exception {
        File file = folder.newFile("supplier.cq4t");
        AtomicInteger calls = new AtomicInteger();
        OverlappingFileLockException failure = new OverlappingFileLockException();
        ThrowingRunnable operation = shared
                ? () -> SingleTableStore.doWithSharedLock(file, ignored -> "unreachable", () -> {
                    calls.incrementAndGet();
                    throw failure;
                })
                : () -> SingleTableStore.doWithExclusiveLock(file, ignored -> "unreachable", () -> {
                    calls.incrementAndGet();
                    throw failure;
                });
        assertSame(failure, assertThrows(OverlappingFileLockException.class, operation));
        assertEquals("supplier may have performed non-repeatable work", 1, calls.get());
        assertEquals("released", SingleTableStore.doWithExclusiveLock(file, ignored -> "released", () -> null));
    }

    @Test(timeout = 20_000)
    public void lockWaitTimesOutPromptlyWithoutInvokingSupplier() throws Exception {
        File file = folder.newFile("locked.cq4t");
        try (RandomAccessFile owner = new RandomAccessFile(file, "rw")) {
            owner.setLength(1);
            try (FileLock lock = owner.getChannel().lock(Long.MAX_VALUE - 1, 1, false)) {
                assertTrue(lock.isValid());
                Process child = JavaProcessBuilder.create(TimedLockProbe.class)
                        .withJvmArguments("-Dchronicle.table.store.timeoutMS=100")
                        .withProgramArguments(file.getAbsolutePath())
                        .start();
                try {
                    assertTrue("child timed out", child.waitFor(10, TimeUnit.SECONDS));
                    assertEquals(JavaProcessBuilder.getProcessStdErr(child), 0, child.exitValue());
                } finally {
                    if (child.isAlive()) {
                        child.destroyForcibly();
                        assertTrue(child.waitFor(5, TimeUnit.SECONDS));
                    }
                }
            }
        }
    }

    public static final class TimedLockProbe {
        public static void main(String[] args) {
            File file = new File(args[0]);
            for (boolean shared : new boolean[]{true, false}) {
                AtomicInteger supplierCalls = new AtomicInteger();
                long start = System.nanoTime();
                IllegalStateException failure = assertThrows(IllegalStateException.class, () -> {
                    if (shared) {
                        SingleTableStore.doWithSharedLock(file, ignored -> "unreachable", () -> {
                            supplierCalls.incrementAndGet();
                            return null;
                        });
                    } else {
                        SingleTableStore.doWithExclusiveLock(file, ignored -> "unreachable", () -> {
                            supplierCalls.incrementAndGet();
                            return null;
                        });
                    }
                });
                long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                assertTrue("unexpected message: " + failure, failure.getMessage().contains("Unable to claim"));
                assertEquals("supplier must not run when lock fails", 0, supplierCalls.get());
                assertTrue("expected short timeout wait, took " + elapsedMs + " ms", elapsedMs < 3_000);
            }
        }
    }
}
