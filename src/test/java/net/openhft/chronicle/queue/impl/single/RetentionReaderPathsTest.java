/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.core.io.BackgroundResourceReleaser;
import net.openhft.chronicle.queue.ChronicleReaderMain;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.RollCycles;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

import java.io.InputStream;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

@DisabledOnOs(OS.WINDOWS)
class RetentionReaderPathsTest {
    @TempDir Path directory;
    private final AtomicLong time = new AtomicLong(18000L * RollCycles.FAST_DAILY.lengthInMillis());

    private Path retainedQueue() throws Exception {
        Path data = Files.createDirectory(directory.resolve("queue"));
        Path oldest;
        try (SingleChronicleQueue q = open(data, false); ExcerptAppender writer = q.createAppender()) {
            oldest = writeFourRolls(writer);
        }
        BackgroundResourceReleaser.releasePendingResources();
        Files.delete(oldest);
        return data;
    }

    private static final List<String> EXPECTED = Arrays.asList("evt-1-a", "evt-1-b", "evt-2-a", "evt-2-b", "evt-3-a", "evt-3-b");

    @Test
    void plainTailerReadsAllSurvivingRecords() throws Exception {
        Path data = retainedQueue();
        Map<String, String> before = snapshot(data);
        int initial = 18000;
        try (SingleChronicleQueue q = open(data, true); ExcerptTailer reader = q.createTailer()) {
            assertTrue(q.isReadOnly());
            int first = q.firstCycle();
            int last = q.lastCycle();
            List<String> seen = new ArrayList<>();
            for (int i = 0; i <= EXPECTED.size(); i++) {
                String text = reader.readText();
                if (text == null)
                    break;
                seen.add(text);
            }
            System.out.println("QUEUE_RETENTION first=" + (first - initial) + " last=" + (last - initial) + " plain=" + seen.size());
            assertEquals(EXPECTED, seen);
        }
        assertEquals(before, snapshot(data));
    }

    @Test
    void cliReadsAllSurvivingRecords() throws Exception {
        Path data = retainedQueue();
        Map<String, String> before = snapshot(data);
        Path out = directory.resolve("reader.out");
        Path err = directory.resolve("reader.err");
        List<String> command = new ArrayList<>();
        command.add(Paths.get(System.getProperty("java.home"), "bin", "java").toString());
        for (String arg : ManagementFactory.getRuntimeMXBean().getInputArguments())
            if (arg.startsWith("--add-opens=") || arg.startsWith("--add-exports="))
                command.add(arg);
        command.addAll(Arrays.asList("-Xmx128m","-Dchronicle.analytics.disable=true","-cp",System.getProperty("java.class.path"),
                ChronicleReaderMain.class.getName(), "-d", data.toString(), "-l"));
        Process cli = new ProcessBuilder(command).redirectOutput(out.toFile()).redirectError(err.toFile()).start();
        try {
            assertTrue(cli.waitFor(20, TimeUnit.SECONDS),"ChronicleReaderMain did not exit");
            assertEquals(0, cli.exitValue(),new String(Files.readAllBytes(err),StandardCharsets.UTF_8));
        } finally {
            if (cli.isAlive()) {
                cli.destroyForcibly();
                assertTrue(cli.waitFor(10, TimeUnit.SECONDS));
            }
        }
        String output = new String(Files.readAllBytes(out),StandardCharsets.UTF_8);
        Matcher tokens = Pattern.compile("evt-[0-3]-[ab]").matcher(output);
        List<String> seen = new ArrayList<>();
        while (tokens.find())
            seen.add(tokens.group());
        System.out.println("QUEUE_RETENTION cli=" + seen.size());
        assertEquals(EXPECTED, seen, output);
        assertEquals(before, snapshot(data));
        System.out.println("QUEUE_RETENTION unchanged=" + before.size());
    }

    private Path writeFourRolls(ExcerptAppender writer) {
        Path oldest = null;
        for (int i = 0; i < 4; i++) {
            if (i > 0)
                time.addAndGet(RollCycles.FAST_DAILY.lengthInMillis());
            writer.writeText("evt-" + i + "-a");
            writer.writeText("evt-" + i + "-b");
            if (i == 0)
                oldest = writer.currentFile().toPath();
        }
        return oldest;
    }

    private SingleChronicleQueue open(Path data, boolean readOnly) {
        return SingleChronicleQueueBuilder.binary(data.toFile()).rollCycle(RollCycles.FAST_DAILY).timeProvider(time::get)
                .testBlockSize().readOnly(readOnly).build();
    }

    private static Map<String, String> snapshot(Path directory) throws Exception {
        Map<String,String> digests = new TreeMap<>();
        try (Stream<Path> files = Files.list(directory)) {
            for (Path file : files.collect(Collectors.toList())) {
                MessageDigest hash = MessageDigest.getInstance("SHA-256");
                try (InputStream in = Files.newInputStream(file)) {
                    byte[] buf = new byte[8192];
                    for (int n; (n = in.read(buf)) != -1;)
                        hash.update(buf,0,n);
                }
                digests.put(file.getFileName().toString(),Base64.getEncoder().encodeToString(hash.digest()));
            }
        }
        return digests;
    }
}
