/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.internal;

import net.openhft.chronicle.queue.QueueTestCommon;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.junit.Assert.*;
import static org.junit.Assume.assumeTrue;

public class AnalyticsHolderTest extends QueueTestCommon {

    @Test
    public void analyticsDebugMessagesDoNotReachStandardOutput() throws IOException, InterruptedException {
        assumeTrue("Chronicle Analytics is not on the classpath", isRealAnalyticsPresent());
        // An empty home directory makes Chronicle Analytics report the missing client id file to its debug logger
        // while the facade is built; no event is sent
        final File workDir = getTmpDir();
        final File home = new File(workDir, "home");
        final File stdoutFile = new File(workDir, "stdout.log");
        final File stderrFile = new File(workDir, "stderr.log");
        assertTrue(home.mkdirs() || home.isDirectory());
        // Use Surefire's expanded classpath: java.class.path may only name a manifest launcher JAR.
        // Filtering that JAR leaves JUnit and Core's test stub reachable through its manifest.
        // Chronicle Analytics mutes itself when JUnit is visible.
        final String productionClasspath = Arrays.stream(System.getProperty("surefire.test.class.path",
                        System.getProperty("java.class.path")).split(File.pathSeparator))
                .filter(entry -> !new File(entry).getName().startsWith("junit") && !entry.endsWith("-tests.jar"))
                .collect(Collectors.joining(File.pathSeparator));

        final List<String> command = new ArrayList<>();
        command.add(Paths.get(System.getProperty("java.home"), "bin", "java").toString());
        command.add("-Dchronicle.analytics.disable=false");
        command.add("-Duser.home=" + home.getAbsolutePath());
        command.add("-cp");
        command.add(productionClasspath);
        command.add(AnalyticsDebugOutputMain.class.getName());

        final Process process = new ProcessBuilder(command)
                .redirectOutput(stdoutFile)
                .redirectError(stderrFile)
                .start();
        final boolean exited;
        try {
            exited = process.waitFor(30, TimeUnit.SECONDS);
        } finally {
            process.destroyForcibly();
            process.waitFor(5, TimeUnit.SECONDS);
        }
        final String stdout = stdoutFile.exists()
                ? new String(Files.readAllBytes(stdoutFile.toPath()), StandardCharsets.UTF_8) : "";
        final String stderr = stderrFile.exists()
                ? new String(Files.readAllBytes(stderrFile.toPath()), StandardCharsets.UTF_8) : "";
        assertTrue("child process timed out:\n" + stdout + stderr, exited);
        assertEquals(stderr, 0, process.exitValue());

        assertFalse("analytics debug output on stdout:\n" + stdout, stdout.contains("Client id file not present"));
        assertTrue("analytics debug output was not routed to Jvm.debug():\n" + stdout + stderr,
                stdout.contains(AnalyticsDebugOutputMain.ROUTED + "true"));
    }

    private static boolean isRealAnalyticsPresent() {
        // looked up as a resource: loading it here would clash with the test-jar stub
        return AnalyticsHolderTest.class.getClassLoader()
                .getResource("net/openhft/chronicle/analytics/internal/VanillaAnalyticsBuilder.class") != null;
    }
}
