/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.main;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

class DumpMainInputTest {
    @TempDir Path dir;

    @Test
    void missingAndUnsupportedCliInputsExitOne() throws Exception {
        Path missing = dir.resolve("missing.cq4");
        Path other = Files.createFile(dir.resolve("notes.txt"));
        checkCli("Usage", new String[0]);
        checkCli("not found", missing.toString());
        checkCli("Unsupported", other.toString());
    }

    @Test
    void javaDumpStillAcceptsAnUnrecognisedPath() throws Exception {
        DumpMain.dump(dir.resolve("absent").toString());
        DumpMain.dump(Files.createFile(dir.resolve("notes.txt")).toString());
    }

    private void checkCli(String diagnostic, String... args) throws Exception {
        List<String> cmd = new ArrayList<>();
        cmd.add(Paths.get(System.getProperty("java.home"), "bin", "java").toString());
        java.lang.management.ManagementFactory.getRuntimeMXBean().getInputArguments().stream()
                .filter(arg -> arg.startsWith("--add-opens=") || arg.startsWith("--add-exports="))
                .forEach(cmd::add);
        cmd.addAll(Arrays.asList("-Dchronicle.analytics.disable=true", "-Duser.home=" + dir,
                "-cp", System.getProperty("java.class.path"), DumpMain.class.getName()));
        cmd.addAll(Arrays.asList(args));
        Path output = Files.createTempFile(dir, "dump", ".log");
        Process proc = new ProcessBuilder(cmd).redirectErrorStream(true).redirectOutput(output.toFile()).start();
        try {
            assertTrue(proc.waitFor(30, TimeUnit.SECONDS));
            String text = new String(Files.readAllBytes(output), StandardCharsets.UTF_8);
            assertEquals(1, proc.exitValue(), text);
            assertTrue(text.contains(diagnostic), text);
        } finally {
            proc.destroyForcibly();
        }
    }
}
