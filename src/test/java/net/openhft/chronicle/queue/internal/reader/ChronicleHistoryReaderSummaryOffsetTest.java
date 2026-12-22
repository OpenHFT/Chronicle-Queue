/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.internal.reader;

import net.openhft.chronicle.core.util.Histogram;
import net.openhft.chronicle.queue.reader.ChronicleHistoryReader;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Pins what the summary output offset ({@code -u}) selects: an index into each histogram's own
 * {@link Histogram#percentilesFor(long)} list, so offsets 0..2 and -1 are fixed, while higher offsets
 * depend on each histogram's sample count.
 */
public class ChronicleHistoryReaderSummaryOffsetTest {

    private static final long OUTLIER_NANOS = 1_000_000_000L;

    /**
     * Samples 1..n-1 plus one large outlier, so the worst value is easy to recognise.
     */
    private static Histogram sampled(int n) {
        Histogram h = new Histogram(60, 4);
        for (int i = 1; i < n; i++)
            h.sampleNanos(i);
        h.sampleNanos(OUTLIER_NANOS);
        return h;
    }

    private static List<String> summary(int offset) {
        List<String> out = new ArrayList<>();
        ChronicleHistoryReader reader = new ChronicleHistoryReader() {
            {
                histos.put("m5000", sampled(5_000));
                histos.put("m50000", sampled(50_000));
            }
        };
        reader.withMessageSink(out::add).withSummaryOutput(offset);
        reader.outputData();
        return out;
    }

    private static long[] values(List<String> out) {
        assertEquals(2, out.size());
        assertEquals("relative_ts,m5000,m50000", out.get(0));
        String[] cells = out.get(1).split(",");
        assertEquals(3, cells.length);
        return new long[]{Long.parseLong(cells[1]), Long.parseLong(cells[2])};
    }

    @Test
    public void offsetsZeroToTwoAndMinusOneAreTheSameInEveryColumn() {
        Histogram small = sampled(5_000);
        Histogram large = sampled(50_000);
        double[] fixed = {0.5, 0.9, 0.99};
        for (int u = 0; u < fixed.length; u++) {
            long[] v = values(summary(u));
            assertEquals((long) small.percentile(fixed[u]), v[0]);
            assertEquals((long) large.percentile(fixed[u]), v[1]);
        }
        long[] worst = values(summary(-1));
        assertEquals((long) small.percentile(1.0), worst[0]);
        assertEquals((long) large.percentile(1.0), worst[1]);
        assertTrue(worst[0] > OUTLIER_NANOS / 2);
        assertTrue(worst[1] > OUTLIER_NANOS / 2);
    }

    @Test
    public void offsetIndexesEachColumnsOwnPercentileList() {
        long[] cells = values(summary(3));
        assertEquals((long) sampled(5_000).getPercentiles()[3], cells[0]);
        assertEquals((long) sampled(50_000).getPercentiles()[3], cells[1]);
    }
}
