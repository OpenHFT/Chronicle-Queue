/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.table;

import net.openhft.chronicle.core.Jvm;
import net.openhft.chronicle.core.OS;
import net.openhft.chronicle.queue.impl.single.CachedMetadataBindingLockTest;
import net.openhft.chronicle.testframework.process.JavaProcessBuilder;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.RandomAccessFile;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeFalse;

public class SingleTableStoreGapRaceTest {
    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    @Test(timeout = 20_000)
    public void releaseBeforeCloseGapPreservesSecondThreadsLock() throws Exception {
        assumeFalse(OS.isWindows());
        File file = folder.newFile("metadata.cq4t");
        try (RandomAccessFile raf = new RandomAccessFile(file, "rw")) {
            raf.setLength(1);
        }

        CountDownLatch aAfterUnlock = new CountDownLatch(1);
        CountDownLatch bEntered = new CountDownLatch(1);
        CountDownLatch aHookDone = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        SingleTableStore.afterUnlockBeforeCloseHook = () -> {
            SingleTableStore.afterUnlockBeforeCloseHook = null;
            aAfterUnlock.countDown();
            try {
                bEntered.await(250, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            } finally {
                aHookDone.countDown();
            }
        };
        try {
            Future<?> threadA = pool.submit(() ->
                    SingleTableStore.doWithExclusiveLock(file, ignored -> "first", () -> null));
            Future<?> threadB = pool.submit(() -> {
                await(aAfterUnlock);
                return SingleTableStore.doWithExclusiveLock(file, ignored -> {
                    bEntered.countDown();
                    await(aHookDone);
                    // Give thread A time to run channel.close() if jvmLock did not serialize it.
                    Jvm.pause(20);
                    assertLockHeld(file);
                    return "second";
                }, () -> null);
            });
            assertEquals("first", threadA.get(10, TimeUnit.SECONDS));
            assertEquals("second", threadB.get(10, TimeUnit.SECONDS));
        } finally {
            SingleTableStore.afterUnlockBeforeCloseHook = null;
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue("timed out waiting for latch", latch.await(5, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static void assertLockHeld(File file) {
        Process probe = JavaProcessBuilder.create(CachedMetadataBindingLockTest.LockProbe.class)
                .withProgramArguments(file.getAbsolutePath())
                .start();
        try {
            assertTrue("LockProbe timed out", probe.waitFor(10, TimeUnit.SECONDS));
            assertEquals("Closing thread A's channel released thread B's POSIX lock: "
                    + JavaProcessBuilder.getProcessStdErr(probe), 0, probe.exitValue());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        } finally {
            if (probe.isAlive()) {
                probe.destroyForcibly();
                try {
                    assertTrue(probe.waitFor(5, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }
}
