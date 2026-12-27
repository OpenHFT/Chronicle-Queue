/*
 * Copyright 2013-2026 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.util;

import net.openhft.chronicle.core.threads.EventHandler;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.impl.single.SingleChronicleQueueBuilder;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import javax.tools.JavaCompiler;
import javax.tools.ToolProvider;
import java.io.File;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.*;

/**
 * Verifies how PretouchUtil handles both a linkage error (NoClassDefFoundError) and an incompatible
 * implementation (ClassCastException) when loading EnterprisePretouchUtil.
 */
public class PretouchFactoryLinkageReviewTest {

    @Rule
    public TemporaryFolder temp = new TemporaryFolder();

    public static final class Child {
        public static void main(String[] args) throws Exception {
            String mode = args[0];
            File queueDir = new File(args[1]);
            try (ChronicleQueue queue = SingleChronicleQueueBuilder.binary(queueDir).testBlockSize().build()) {
                // Even when EnterprisePretouchUtil fails to link or cast, event-handler fallback must stay usable.
                EventHandler handler = queue.createPretoucherEventHandler();
                assertNotNull("Fallback EventHandler must be returned", handler);
                assertFalse(handler.action());

                UnsupportedOperationException first = assertThrows(
                        UnsupportedOperationException.class, queue::createPretoucher);
                assertNotNull("Root cause of factory load failure must be preserved on UnsupportedOperationException",
                        first.getCause());
                if ("linkage".equals(mode)) {
                    assertTrue("Expected LinkageError cause but got " + first.getCause(),
                            first.getCause() instanceof LinkageError);
                } else if ("incompatible".equals(mode)) {
                    assertTrue("Expected ClassCastException cause but got " + first.getCause(),
                            first.getCause() instanceof ClassCastException);
                }

                // A second call must also throw UnsupportedOperationException, not NoClassDefFoundError.
                UnsupportedOperationException second = assertThrows(
                        UnsupportedOperationException.class, queue::createPretoucher);
                assertSame(first.getCause(), second.getCause());
            }
            System.out.println("PRETOUCH_PROBE_OK");
        }
    }

    @Test
    public void linkageFailureInEnterpriseFactoryFallsBackCleanlyAndPreservesCause() throws Exception {
        Path classesDir = temp.newFolder("linkage-classes").toPath();
        Path pkgDir = Files.createDirectories(classesDir.resolve("software/chronicle/enterprise/queue/pretoucher"));
        Path missingDep = pkgDir.resolve("MissingNativeDependency.java");
        Path factorySrc = pkgDir.resolve("EnterprisePretouchUtil.java");

        Files.write(missingDep, (
                "package software.chronicle.enterprise.queue.pretoucher;\n" +
                "public class MissingNativeDependency {\n" +
                "}\n").getBytes(StandardCharsets.UTF_8));
        Files.write(factorySrc, (
                "package software.chronicle.enterprise.queue.pretoucher;\n" +
                "public final class EnterprisePretouchUtil extends MissingNativeDependency {\n" +
                "    public EnterprisePretouchUtil() {\n" +
                "    }\n" +
                "}\n").getBytes(StandardCharsets.UTF_8));

        compile(classesDir, missingDep, factorySrc);
        // Delete MissingNativeDependency.class so Class.forName throws a raw NoClassDefFoundError (LinkageError).
        assertTrue(Files.deleteIfExists(pkgDir.resolve("MissingNativeDependency.class")));

        runChild(classesDir, "linkage");
    }

    @Test
    public void incompatibleEnterpriseFactoryPreservesClassCastCause() throws Exception {
        Path classesDir = temp.newFolder("incompatible-classes").toPath();
        Path pkgDir = Files.createDirectories(classesDir.resolve("software/chronicle/enterprise/queue/pretoucher"));
        Path factorySrc = pkgDir.resolve("EnterprisePretouchUtil.java");

        Files.write(factorySrc, (
                "package software.chronicle.enterprise.queue.pretoucher;\n" +
                "public final class EnterprisePretouchUtil {\n" +
                "    public EnterprisePretouchUtil() {}\n" +
                "}\n").getBytes(StandardCharsets.UTF_8));

        compile(classesDir, factorySrc);
        runChild(classesDir, "incompatible");
    }

    private static void compile(Path outDir, Path... sources) {
        JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        assertNotNull("JDK JavaCompiler required", compiler);
        List<String> args = new ArrayList<>();
        args.add("-d");
        args.add(outDir.toString());
        for (Path src : sources)
            args.add(src.toString());
        int rc = compiler.run(null, null, null, args.toArray(new String[0]));
        assertEquals("javac failed", 0, rc);
    }

    private void runChild(Path prependedClasses, String mode) throws Exception {
        File queueDir = temp.newFolder("queue-" + mode);
        Path log = temp.newFile("child-" + mode + ".log").toPath();
        List<String> cmd = new ArrayList<>();
        cmd.add(Paths.get(System.getProperty("java.home"), "bin", "java").toString());
        for (String arg : ManagementFactory.getRuntimeMXBean().getInputArguments()) {
            if (arg.startsWith("--add-opens") || arg.startsWith("--add-exports"))
                cmd.add(arg);
        }
        cmd.add("-Dchronicle.analytics.disable=true");
        cmd.add("-cp");
        cmd.add(prependedClasses.toAbsolutePath() + File.pathSeparator + System.getProperty("java.class.path"));
        cmd.add(Child.class.getName());
        cmd.add(mode);
        cmd.add(queueDir.getAbsolutePath());

        Process proc = new ProcessBuilder(cmd).redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try {
            assertTrue("Child JVM timed out", proc.waitFor(45, TimeUnit.SECONDS));
            String output = new String(Files.readAllBytes(log), StandardCharsets.UTF_8);
            assertEquals("Child JVM failed for mode=" + mode + ":\n" + output, 0, proc.exitValue());
            assertTrue(output, Arrays.asList(output.split("\\R")).contains("PRETOUCH_PROBE_OK"));
        } finally {
            if (proc.isAlive()) {
                proc.destroyForcibly();
                proc.waitFor(5, TimeUnit.SECONDS);
            }
        }
    }
}
