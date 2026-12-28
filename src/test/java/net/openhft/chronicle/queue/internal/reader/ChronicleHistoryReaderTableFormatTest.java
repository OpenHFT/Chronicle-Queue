/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.internal.reader;

import net.openhft.chronicle.core.util.Histogram;
import net.openhft.chronicle.queue.reader.ChronicleHistoryReader;
import net.openhft.chronicle.wire.VanillaMessageHistory;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Checks the layout of the percentile table printed by {@link ChronicleHistoryReader#outputData()}.
 */
public class ChronicleHistoryReaderTableFormatTest {

    static final class FeedingReader extends ChronicleHistoryReader {
        void feed(String methodName, VanillaMessageHistory history) {
            processMessage(methodName, history);
        }
    }

    private static List<String> table(boolean histosByMethod) {
        List<String> out = new ArrayList<>();
        FeedingReader reader = new FeedingReader();
        reader.withHistosByMethod(histosByMethod).withMessageSink(out::add);
        for (int i = 0; i < 3; i++) {
            VanillaMessageHistory h = new VanillaMessageHistory();
            h.addTiming(1_000);
            h.addSource(1, 10 + i);
            h.addTiming(2_000);
            h.addTiming(3_000);
            h.addSource(2, 20 + i);
            h.addTiming(4_000);
            h.addTiming(6_000);
            reader.feed("onNewOrderSingle", h);
        }
        reader.outputData();
        return out;
    }

    private static void assertColumnsAligned(List<String> out) {
        assertEquals("Timings below in NANOSECONDS", out.get(0));
        String header = out.get(1);
        for (String row : out.subList(2, out.size()))
            assertEquals(header.length(), row.length(), row);
        // each header label ends where the count below it ends
        String count = out.get(2);
        String[] labels = header.substring(16).trim().split(" +");
        int pos = 16;
        for (String label : labels) {
            int end = header.indexOf(label, pos) + label.length();
            assertTrue(Character.isDigit(count.charAt(end - 1)) && count.charAt(end) == ' ', label);
            pos = end;
        }
    }

    @Test
    public void longHistogramIdsKeepColumnsAligned() {
        List<String> out = table(true);
        assertTrue(out.get(1).contains("startTo1_onNewOrderSingle"), out.get(1));
        assertColumnsAligned(out);
    }

    @Test
    public void shortHistogramIdsKeepTwelveCharacterColumns() {
        List<String> out = table(false);
        assertEquals("sourceId        " +
                "           1 " +
                "    startTo1 " +
                "           2 " +
                "        1to2 " +
                "    endToEnd ", out.get(1));
        assertEquals("count:          " +
                "           3            3            3            3            3 ", out.get(2));
        assertColumnsAligned(out);
    }

    @Test
    public void numbersUseAsciiDigitsInAnyDefaultLocale() {
        Locale saved = Locale.getDefault();
        List<String> arabic;
        try {
            Locale.setDefault(Locale.forLanguageTag("ar-EG"));
            arabic = table(false);
        } finally {
            Locale.setDefault(saved);
        }
        Locale.setDefault(Locale.US);
        List<String> us;
        try {
            us = table(false);
        } finally {
            Locale.setDefault(saved);
        }
        for (String row : arabic)
            assertTrue(row.chars().allMatch(c -> c < 128), row);
        assertEquals(us, arabic);
    }

    @Test
    public void tableSelectsTheNamedPercentileForEachSampleCount() {
        for (int count : new int[]{10_000, 10_001, 99_999, 100_000, 300_000, 1_000_000}) {
            Histogram histogram = new Histogram(60, 4);
            for (int i = 1; i <= count; i++)
                histogram.sampleNanos(i > count * 0.998 ? 3_000_000 : i);
            List<String> lines = new ArrayList<>();
            try (ChronicleHistoryReader reader = new ChronicleHistoryReader() {{ histos.put("x", histogram); }}) {
                reader.withMessageSink(lines::add);
                reader.outputData();
            }
            double[] fractions = Histogram.percentilesFor(count);
            double[] values = histogram.getPercentiles();
            double[] targets = {0.999, 0.9999, 0.99999, 0.999999};
            String[] labels = {"99.9:", "99.99:", "99.999:", "99.9999:"};
            for (int i = 0; i < targets.length; i++) {
                int position = java.util.Arrays.binarySearch(fractions, targets[i]);
                String label = labels[i];
                String row = lines.stream().filter(line -> line.startsWith(label)).findFirst().get();
                assertEquals(position < 0 ? "" : Long.toString((long) values[position]),
                        row.substring(label.length()).trim(), count + " samples, " + label);
            }
        }
    }

    @Test
    public void overRangeValuesUseTheSameNumericRepresentationAsCsv() {
        Histogram histogram = new Histogram(3, 1);
        histogram.sampleNanos(1_000_000_000L);
        List<String> lines = new ArrayList<>();
        try (ChronicleHistoryReader reader = new ChronicleHistoryReader() {{ histos.put("one", histogram); }}) {
            reader.withMessageSink(lines::add);
            reader.outputData();
            String worst = lines.get(lines.size() - 1);
            assertEquals(lines.get(1).length(), worst.length());
            assertEquals(Long.toString(Long.MAX_VALUE), worst.substring("worst:".length()).trim());
            lines.clear();
            reader.withSummaryOutput(-1).outputData();
            assertEquals(Long.toString(Long.MAX_VALUE), lines.get(1).split(",")[1]);
        }
    }
}
