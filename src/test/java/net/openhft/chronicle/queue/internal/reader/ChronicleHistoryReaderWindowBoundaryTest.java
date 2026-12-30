/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.internal.reader;

import net.openhft.chronicle.bytes.MethodReader;
import net.openhft.chronicle.core.Jvm;
import net.openhft.chronicle.core.onoes.ExceptionKey;
import net.openhft.chronicle.core.io.BackgroundResourceReleaser;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.impl.single.SingleChronicleQueueBuilder;
import net.openhft.chronicle.queue.reader.ChronicleHistoryReader;
import net.openhft.chronicle.wire.MessageHistory;
import net.openhft.chronicle.wire.VanillaMessageHistory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies ChronicleHistoryReader window flush boundary assignment using a controlled source clock:
 * events strictly before (< k*W), exactly at (== k*W), and strictly after (> k*W) a flush boundary,
 * a late out-of-order event from a prior closed window, an idle window with zero arrivals,
 * and single final-window flushing at EOF.
 */
class ChronicleHistoryReaderWindowBoundaryTest {

    @TempDir
    Path directory;

    @AfterEach
    void releaseQueueMappings() {
        // JUnit deletes the temporary directory immediately after this callback.
        BackgroundResourceReleaser.releasePendingResources();
    }

    @FunctionalInterface
    public interface TimedEvent {
        void onTick(String symbol);
    }

    static final class ControlledClockHistory extends VanillaMessageHistory {
        private long[] script;
        private int cursor;

        void schedule(long originNs, long hopReceiveNs, long hopProcessDoneNs) {
            this.script = new long[]{originNs, hopReceiveNs, hopProcessDoneNs, hopProcessDoneNs + 1_000L, hopProcessDoneNs + 2_000L};
            this.cursor = 0;
        }

        @Override
        protected long nanoTime() {
            return script[cursor++];
        }
    }

    @Test
    void assignsBoundarySamplesOnceExcludesPriorWindowLateArrivalsAndFlushesFinalWindowOnce() {
        Path hop1Dir = directory.resolve("hop1");
        Path hop2Dir = directory.resolve("hop2");
        MessageHistory saved = MessageHistory.get();
        ControlledClockHistory clock = new ControlledClockHistory();
        clock.addSourceDetails(true);
        MessageHistory.set(clock);

        try (ChronicleQueue q1 = SingleChronicleQueueBuilder.binary(hop1Dir).testBlockSize().sourceId(1).build();
             ChronicleQueue q2 = SingleChronicleQueueBuilder.binary(hop2Dir).testBlockSize().sourceId(2).build()) {
            TimedEvent ingress = q1.methodWriterBuilder(TimedEvent.class).get();
            TimedEvent processor = q2.methodWriterBuilder(TimedEvent.class).get();
            MethodReader pipe = q1.createTailer().methodReader(processor);

            // Window 1 [1_000_000, 2_000_000):
            //   Event 1: origin = 1_100_000 ns (100 us) -> must NOT prematurely flush on sample #1!
            //   Event 2: origin = 1_999_999 ns (1 ns BEFORE boundary 2_000_000, 200 us) -> Window 1
            emit(clock, ingress, pipe, 1_100_000L, 100_000L, "W1-first");
            emit(clock, ingress, pipe, 1_999_999L, 200_000L, "W1-before-flush");

            // Window 2 [2_000_000, 3_000_000):
            //   Event 3: origin = 2_000_000 ns (EXACTLY AT boundary 2_000_000, 300 us) -> Window 2
            //   Event 4: origin = 2_000_001 ns (1 ns AFTER boundary 2_000_000, 400 us) -> Window 2
            emit(clock, ingress, pipe, 2_000_000L, 300_000L, "W2-at-flush");
            emit(clock, ingress, pipe, 2_000_001L, 400_000L, "W2-after-flush");

            // Late out-of-order event from Window 1 arriving after Window 2 is active (900 us outlier!):
            // Must be counted in lateSamples() and MUST NOT contaminate Window 2's 400 us worst latency
            // or re-emit a backwards Window 1 row!
            emit(clock, ingress, pipe, 1_500_000L, 900_000L, "W1-late-outlier");

            // Window 3 [3_000_000, 4_000_000): IDLE INTERVAL CONTROL (zero events)

            // Window 4 [4_000_000, 5_000_000):
            //   Event 6: origin = 4_500_000 ns (500 us) -> final partial window must flush ONCE at EOF!
            emit(clock, ingress, pipe, 4_500_000L, 500_000L, "W4-after-idle");
        } finally {
            MessageHistory.set(saved);
        }

        // 1. Check CSV summary output (-u -1 => worst latency in MICROSECONDS per 1,000 us == 1,000,000 ns window)
        List<String> csvLines = new ArrayList<>();
        try (ChronicleHistoryReader reader = new ChronicleHistoryReader()) {
            reader.withBasePath(hop2Dir)
                    .withTimeUnit(TimeUnit.MICROSECONDS)
                    .withMeasurementWindow(1_000)
                    .withSummaryOutput(-1)
                    .withMessageSink(csvLines::add)
                    .execute();
            assertEquals(1L, reader.lateSamples(), "Expected exactly 1 excluded prior-window late sample");
        }

        // Expect header + 3 populated windows (Window 1 ~200us, Window 2 ~400us uncontaminated by 900us late sample, Window 4 ~500us)
        assertEquals(4, csvLines.size(), "Unexpected CSV lines: " + csvLines);
        assertEquals("relative_ts,1,startTo1", csvLines.get(0));
        long w1Worst = Long.parseLong(csvLines.get(1).split(",")[2]);
        long w2Worst = Long.parseLong(csvLines.get(2).split(",")[2]);
        long w4Worst = Long.parseLong(csvLines.get(3).split(",")[2]);
        assertTrue(w1Worst >= 195 && w1Worst <= 220, "Window 1 contaminated or prematurely flushed: " + csvLines);
        assertTrue(w2Worst >= 395 && w2Worst <= 420, "Window 2 missed boundary sample or was contaminated by late 900us sample: " + csvLines);
        assertTrue(w4Worst >= 495 && w4Worst <= 520, "Final window after idle interval dropped or duplicated at EOF: " + csvLines);

        // 2. Check full table output counts per window (2 + 2 + 1 == 5 in-order events; 1 late event excluded; idle window skipped)
        List<String> tableLines = new ArrayList<>();
        try (ChronicleHistoryReader reader = new ChronicleHistoryReader()) {
            reader.withBasePath(hop2Dir)
                    .withTimeUnit(TimeUnit.MICROSECONDS)
                    .withMeasurementWindow(1_000)
                    .withMessageSink(tableLines::add)
                    .execute();
            assertEquals(1L, reader.lateSamples());
        }
        List<String> countRows = new ArrayList<>();
        for (String line : tableLines) {
            if (line.startsWith("count:")) {
                countRows.add(line.substring("count:".length()).trim().split("\\s+")[0]);
            }
        }
        assertEquals(Arrays.asList("2", "2", "1"), countRows,
                "Each in-order boundary sample must contribute once to its agreed window: " + tableLines);
    }


    @Test
    void rateLimitsOutOfOrderSampleWarningsToOneSummaryPerWindowWithExactCount() {
        Path hop1Dir = directory.resolve("ratelimit-hop1");
        Path hop2Dir = directory.resolve("ratelimit-hop2");
        MessageHistory saved = MessageHistory.get();
        ControlledClockHistory clock = new ControlledClockHistory();
        clock.addSourceDetails(true);
        MessageHistory.set(clock);

        try (ChronicleQueue q1 = SingleChronicleQueueBuilder.binary(hop1Dir).testBlockSize().sourceId(1).build();
             ChronicleQueue q2 = SingleChronicleQueueBuilder.binary(hop2Dir).testBlockSize().sourceId(2).build()) {
            TimedEvent ingress = q1.methodWriterBuilder(TimedEvent.class).get();
            TimedEvent processor = q2.methodWriterBuilder(TimedEvent.class).get();
            MethodReader pipe = q1.createTailer().methodReader(processor);

            // Window 1 (index 1)
            emit(clock, ingress, pipe, 1_100_000L, 100_000L, "W1");
            // Window 2 (index 2) + 5 late prior-window samples -> must emit EXACTLY 1 warning with count 5
            emit(clock, ingress, pipe, 2_100_000L, 200_000L, "W2");
            for (int i = 0; i < 5; i++) {
                emit(clock, ingress, pipe, 1_200_000L + i * 1_000L, 900_000L, "W2-late-" + i);
            }
            // Window 3 (index 3) + 3 late prior-window samples -> must emit EXACTLY 1 warning with count 3
            emit(clock, ingress, pipe, 3_100_000L, 300_000L, "W3");
            for (int i = 0; i < 3; i++) {
                emit(clock, ingress, pipe, 2_200_000L + i * 1_000L, 800_000L, "W3-late-" + i);
            }
        } finally {
            MessageHistory.set(saved);
        }

        Map<ExceptionKey, Integer> recorded = Jvm.recordExceptions();
        try (ChronicleHistoryReader reader = new ChronicleHistoryReader()) {
            reader.withBasePath(hop2Dir)
                    .withTimeUnit(TimeUnit.MICROSECONDS)
                    .withMeasurementWindow(1_000)
                    .withSummaryOutput(-1)
                    .withMessageSink(line -> { })
                    .execute();
            assertEquals(8L, reader.lateSamples(), "Expected 5 + 3 = 8 excluded late samples");
        } finally {
            Jvm.resetExceptionHandlers();
        }

        int totalOutOfOrderWarnings = 0;
        int window2SummaryCount = 0;
        int window3SummaryCount = 0;
        for (Map.Entry<ExceptionKey, Integer> entry : recorded.entrySet()) {
            String msg = entry.getKey().message();
            if (msg != null && msg.contains("out-of-order history sample")) {
                totalOutOfOrderWarnings += entry.getValue();
                if (msg.contains("Excluded 5 out-of-order history sample(s)") && msg.contains("window 2")) {
                    window2SummaryCount += entry.getValue();
                }
                if (msg.contains("Excluded 3 out-of-order history sample(s)") && msg.contains("window 3")) {
                    window3SummaryCount += entry.getValue();
                }
            }
        }
        assertEquals(2, totalOutOfOrderWarnings,
                "Expected exactly 1 warning per window with late samples (2 total), got: " + recorded);
        assertEquals(1, window2SummaryCount, "Expected exactly 1 summary warning with count 5 for window 2: " + recorded);
        assertEquals(1, window3SummaryCount, "Expected exactly 1 summary warning with count 3 for window 3: " + recorded);
    }

    private static void emit(ControlledClockHistory clock, TimedEvent ingress, MethodReader pipe,
                             long originNs, long hop1DurationNs, String symbol) {
        clock.schedule(originNs, originNs + 5_000L, originNs + 5_000L + hop1DurationNs);
        ingress.onTick(symbol);
        assertTrue(pipe.readOne());
    }
}
