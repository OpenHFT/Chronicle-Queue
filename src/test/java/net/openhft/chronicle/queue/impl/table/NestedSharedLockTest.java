/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.table;

import net.openhft.chronicle.core.OS;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeFalse;

public class NestedSharedLockTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    @Test
    public void nestedReadShouldNotDropOuterReadLock() throws Exception {
        assumeFalse(OS.isWindows());
        final String timeoutProp = "chronicle.table.store.timeoutMS";
        final String previous = System.getProperty(timeoutProp);
        System.setProperty(timeoutProp, "100");
        try {
            File file = folder.newFile("metadata.cq4t");
            SingleTableStore.doWithSharedLock(file, ignored -> {
                assertEquals("before nested read", 0, externalExclusive(file));
                assertEquals("ok", SingleTableStore.doWithSharedLock(file, nested -> "ok", () -> null));
                assertEquals("external writer entered during outer read", 0, externalExclusive(file));
                return null;
            }, () -> null);
            assertEquals("after unlocking", 2, externalExclusive(file));
        } finally {
            if (previous == null)
                System.clearProperty(timeoutProp);
            else
                System.setProperty(timeoutProp, previous);
        }
    }

    @Test
    public void sharedToExclusiveUpgradeFailsFastWithoutDroppingOuterReadLock() throws Exception {
        assumeFalse(OS.isWindows());
        File file = folder.newFile("metadata-upgrade.cq4t");
        SingleTableStore.doWithSharedLock(file, ignored -> {
            assertEquals("before upgrade attempt", 0, externalExclusive(file));
            IllegalStateException thrown = assertThrows(IllegalStateException.class,
                    () -> SingleTableStore.doWithExclusiveLock(file, nested -> "bad", () -> null));
            assertTrue(thrown.getMessage(), thrown.getMessage().contains("shared"));
            assertEquals("external writer entered after rejected upgrade", 0, externalExclusive(file));
            return null;
        }, () -> null);
        assertEquals("after unlocking", 2, externalExclusive(file));
    }

    static int externalExclusive(File file) {
        Process child = null;
        try {
            child = new ProcessBuilder(
                    new File(System.getProperty("java.home"), "bin/java").getPath(),
                    "-cp", System.getProperty("java.class.path"),
                    LockProbe.class.getName(),
                    file.getAbsolutePath()).start();
            assertTrue(child.waitFor(5, TimeUnit.SECONDS));
            return child.exitValue();
        } catch (Exception e) {
            throw new AssertionError(e);
        } finally {
            if (child != null && child.isAlive()) {
                child.destroyForcibly();
            }
        }
    }

    public static class LockProbe {
        public static void main(String[] args) throws Exception {
            try (FileChannel ch = FileChannel.open(new File(args[0]).toPath(), StandardOpenOption.WRITE);
                 FileLock l = ch.tryLock(Long.MAX_VALUE - 1, 1, false)) {
                if (l != null)
                    System.exit(2);
            }
        }
    }
}
