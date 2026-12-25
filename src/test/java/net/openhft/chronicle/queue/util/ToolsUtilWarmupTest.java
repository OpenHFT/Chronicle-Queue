/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.util;

import net.openhft.chronicle.core.io.BackgroundResourceReleaser;
import net.openhft.chronicle.core.Jvm;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.Assume;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.junit.Assert.*;

public class ToolsUtilWarmupTest {
    @Rule
    public TemporaryFolder temporary = new TemporaryFolder(new File("target"));

    @Test
    public void lazyConcurrentWarmupRunsOnceAndCleansUp() throws Exception {
        runChild("success");
    }

    @Test
    public void initializationFailureWarnsOnceWithoutRetry() throws Exception {
        runChild("failure");
    }

    @Test
    public void warmupDrainsDeferredResourceReleases() throws Exception {
        runChild("deferred");
    }

    @Test
    public void deleteFailureWarnsOnceWithoutThrowing() throws Exception {
        assumeReadOnlyEnforced();
        runChild("delete-failure");
    }

    @Test
    public void warmupFailureFollowedByDeleteFailurePreservesPrimary() throws Exception {
        assumeReadOnlyEnforced();
        runChild("warmup-and-delete-failure");
    }

    private void assumeReadOnlyEnforced() throws Exception {
        File probe = temporary.newFolder("permission-probe");
        try {
            Assume.assumeTrue("Cannot clear write permission on probe directory", probe.setWritable(false, false));
            Assume.assumeFalse("Running as root or filesystem ignores read-only directories",
                    Files.isWritable(probe.toPath()));
        } finally {
            probe.setWritable(true, false);
        }
    }

    private void runChild(String mode) throws Exception {
        Path scratch = temporary.getRoot().toPath().resolve("scratch");
        Path output = temporary.getRoot().toPath().resolve("child.log");
        List<String> command = new ArrayList<>();
        command.add(Paths.get(System.getProperty("java.home"), "bin", "java").toString());
        command.addAll(ManagementFactory.getRuntimeMXBean().getInputArguments());
        if ("deferred".equals(mode))
            command.add("-Dbackground.releaser.thread=false");
        command.add("-Djava.io.tmpdir=" + scratch.toAbsolutePath());
        command.add("-cp");
        command.add(System.getProperty("java.class.path"));
        command.add(Child.class.getName());
        command.add(mode);
        Process process = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(output.toFile()).start();
        try {
            assertTrue("Warm-up child timed out", process.waitFor(60, TimeUnit.SECONDS));
            String text = new String(Files.readAllBytes(output), StandardCharsets.UTF_8);
            assertEquals(text, 0, process.exitValue());
            assertTrue(text, text.contains("warm-up checks passed"));
        } finally {
            process.destroyForcibly();
            assertTrue("Child did not stop", process.waitFor(5, TimeUnit.SECONDS));
        }
    }

    public static class Child {
        public static void main(String[] args) throws Exception {
            Path scratch = Paths.get(System.getProperty("java.io.tmpdir"));
            if ("delete-failure".equals(args[0]) || "warmup-and-delete-failure".equals(args[0])) {
                boolean failWarmup = "warmup-and-delete-failure".equals(args[0]);
                Files.createDirectories(scratch);
                List<Throwable> warningFailures = new ArrayList<>();
                List<Path> createdDirs = new ArrayList<>();
                Jvm.setWarnExceptionHandler((logger, message, failure) -> {
                    if (ToolsUtil.class.getName().equals(logger.getName()) && failure != null)
                        warningFailures.add(failure);
                });
                Jvm.setDebugExceptionHandler((logger, message, failure) -> {
                    if (message != null && message.startsWith("Warming Queue indexing in ")) {
                        Path created = Paths.get(message.substring("Warming Queue indexing in ".length()));
                        createdDirs.add(created);
                        if (failWarmup)
                            assertTrue(created.toFile().setWritable(false, false));
                        assertTrue(scratch.toFile().setWritable(false, false));
                    }
                });
                try {
                    ToolsUtil.warmup();
                    assertEquals("Expected exactly one warning: " + warningFailures, 1, warningFailures.size());
                    Throwable recorded = warningFailures.get(0);
                    if (failWarmup) {
                        assertTrue(String.valueOf(recorded.getMessage()),
                                recorded.getMessage().contains("Unable to warm Queue indexing"));
                        assertEquals("Expected cleanup failure as suppressed", 1, recorded.getSuppressed().length);
                        assertTrue(String.valueOf(recorded.getSuppressed()[0].getMessage()),
                                recorded.getSuppressed()[0].getMessage().contains("Unable to delete directory")
                                        && recorded.getSuppressed()[0].getMessage().contains(createdDirs.get(0).toString()));
                    } else {
                        assertTrue(String.valueOf(recorded.getMessage()),
                                recorded.getMessage().contains("Unable to delete Queue warm-up files"));
                    }
                } finally {
                    scratch.toFile().setWritable(true, false);
                    for (Path created : createdDirs)
                        created.toFile().setWritable(true, false);
                    Jvm.resetExceptionHandlers();
                }
            } else if ("failure".equals(args[0])) {
                AtomicInteger warnings = new AtomicInteger();
                Jvm.setWarnExceptionHandler((logger, message, failure) -> {
                    if (ToolsUtil.class.getName().equals(logger.getName()) && failure != null)
                        warnings.incrementAndGet();
                });
                // Native bootstrap can create the scratch directory on Windows. An existing file
                // is an unusable parent on every platform and makes the warm-up failure deterministic.
                Files.createDirectories(scratch);
                Path blockedParent = scratch.resolve("not-a-directory");
                Files.write(blockedParent, new byte[]{1});
                String originalTemp = System.setProperty("java.io.tmpdir", blockedParent.toString());
                try {
                    ToolsUtil.warmup();
                    assertEquals(1, warnings.get());
                    ToolsUtil.warmup();
                    assertEquals(1, warnings.get());
                    assertArrayEquals(new byte[]{1}, Files.readAllBytes(blockedParent));
                } finally {
                    System.setProperty("java.io.tmpdir", originalTemp);
                }
                assertNoWarmupFiles(scratch);
            } else {
                Files.createDirectories(scratch);
                AtomicBoolean released = new AtomicBoolean();
                if ("deferred".equals(args[0]))
                    BackgroundResourceReleaser.run(() -> released.set(true));
                Path unrelated = scratch.resolve("native-library-fixture.dll");
                Files.write(unrelated, new byte[]{1, 2, 3});
                // A polling WatchService can miss a directory created and deleted between polls.
                // The child process captures the synchronous creation diagnostic instead.
                AtomicInteger directories = new AtomicInteger();
                Jvm.setDebugExceptionHandler((logger, message, failure) -> {
                    if (IndexWarmup.class.getName().equals(logger.getName())
                            && message.startsWith("Warming Queue indexing in "))
                        directories.incrementAndGet();
                });
                {
                    Class.forName(ToolsUtil.class.getName());
                    ToolsUtil.warnIfResourceTracing();
                    assertNoWarmupFiles(scratch);
                    assertEquals("Ordinary utility use started warm-up", 0, directories.get());
                    ExecutorService threads = Executors.newFixedThreadPool(8);
                    CountDownLatch start = new CountDownLatch(1);
                    List<Future<?>> calls = new ArrayList<>();
                    try {
                        for (int i = 0; i < 8; i++) {
                            calls.add(threads.submit(() -> {
                                start.await();
                                ToolsUtil.warmup();
                                assertNoWarmupFiles(scratch);
                                return null;
                            }));
                        }
                        start.countDown();
                        for (Future<?> call : calls)
                            call.get(45, TimeUnit.SECONDS);
                        ToolsUtil.warmup();
                        if ("deferred".equals(args[0]))
                            assertTrue("Deferred releases remain after warm-up", released.get());
                        assertNoWarmupFiles(scratch);
                        assertArrayEquals(new byte[]{1, 2, 3}, Files.readAllBytes(unrelated));
                        assertEquals("Warm-up must create exactly one queue", 1, directories.get());
                    } finally {
                        threads.shutdownNow();
                        assertTrue(threads.awaitTermination(5, TimeUnit.SECONDS));
                    }
                }
            }
            System.out.println("warm-up checks passed");
        }

        private static void assertNoWarmupFiles(Path directory) throws Exception {
            try (Stream<Path> files = Files.list(directory)) {
                // Native libraries may create their own files in java.io.tmpdir, particularly on Windows.
                // Only this utility's owned directory prefix establishes its cleanup contract.
                assertEquals("Warm-up files remain", 0, files.filter(path ->
                        path.getFileName().toString().startsWith("chronicle-queue-index-warmup-")).count());
            }
        }
    }
}
