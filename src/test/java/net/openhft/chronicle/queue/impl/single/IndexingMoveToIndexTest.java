/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class IndexingMoveToIndexTest extends IndexingTestCommon {

    @Test
    void noDataNegativeIndex() {
        assertFalse(tailer.moveToIndex(-1));
        assertEquals(0, tailer.index());
    }

    @Test
    void someDataNegativeIndex() {
        appender.writeText("a");
        assertFalse(tailer.moveToIndex(-1));
        assertEquals(0, tailer.index());
    }

    @Test
    void noData() {
        assertFalse(tailer.moveToIndex(0));
        assertEquals(0, tailer.index());
    }

    @Test
    void onEntry() {
        appender.writeText("test");
        assertTrue(tailer.moveToIndex(0));
        assertEquals(0, tailer.index());
    }

    /**
     * Even though the entry doesn't exist the tailer index is still moved to this position, because it is the next
     * index of the last cycle: the tailer waits for it, see {@link net.openhft.chronicle.queue.ExcerptTailer#moveToIndex(long)}.
     */
    @Test
    void moveNonExistent() {
        appender.writeText("test");
        assertFalse(tailer.moveToIndex(1));
        assertEquals(1, tailer.index());
        assertNull(tailer.readText());
    }

    /**
     * Unlike {@link #moveNonExistent()}, cycle 1 has rolled, so sequence 10 can never be written and the tailer stays where it was.
     */
    @Test
    void moveNonExistentAtEndOfCycle() {
        appender.writeText("a");
        timeProvider.advanceMillis(1_001);
        appender.writeText("b");
        timeProvider.advanceMillis(1_001);
        appender.writeText("c");
        timeProvider.advanceMillis(1_001);
        long nonExistentIndex = queue.rollCycle().toIndex(1, 10);
        assertFalse(tailer.moveToIndex(nonExistentIndex));
        assertEquals(0, tailer.index());
        assertEquals("a", tailer.readText());
    }
}
