/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.rollcycles;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Pins the per-cycle capacity and sequence width of each {@link LargeRollCycles} constant,
 * so the values quoted in its Javadoc and in the README can be checked against the code.
 */
class LargeRollCyclesCapacityTest {

    private static int sequenceBits(LargeRollCycles rollCycle) {
        // index of cycle 1, sequence 0 is 1L << cycleShift
        return Long.numberOfTrailingZeros(rollCycle.toIndex(1, 0));
    }

    private static void assertCapacity(LargeRollCycles rollCycle, long expectedMax, int expectedBits) {
        assertEquals(expectedMax, rollCycle.maxMessagesPerCycle(), rollCycle.name());
        assertEquals(expectedBits, sequenceBits(rollCycle), rollCycle.name());
        assertEquals(expectedMax - 1, rollCycle.toSequenceNumber(rollCycle.toIndex(0, expectedMax - 1)), rollCycle.name());
    }

    @Test
    void largeHourlyCapacity() {
        assertCapacity(LargeRollCycles.LARGE_HOURLY, 0xffffffffL, 32);
    }

    @Test
    void largeDailyCapacity() {
        assertCapacity(LargeRollCycles.LARGE_DAILY, 0x1fffffffffL, 37);
    }

    @Test
    void xlargeDailyCapacityIs38Bits() {
        assertCapacity(LargeRollCycles.XLARGE_DAILY, 0x3fffffffffL, 38);
        assertEquals(274_877_906_943L, LargeRollCycles.XLARGE_DAILY.maxMessagesPerCycle());
    }

    @Test
    void hugeDailyCapacityIs40Bits() {
        assertCapacity(LargeRollCycles.HUGE_DAILY, 0xffffffffffL, 40);
        assertEquals(1_099_511_627_775L, LargeRollCycles.HUGE_DAILY.maxMessagesPerCycle());
    }

    @Test
    void hugeDailyXSparseIsTheCycleWith48BitSequence() {
        assertEquals(0xffffffffffffL, SparseRollCycles.HUGE_DAILY_XSPARSE.maxMessagesPerCycle());
        assertEquals(48, Long.numberOfTrailingZeros(SparseRollCycles.HUGE_DAILY_XSPARSE.toIndex(1, 0)));
    }
}
