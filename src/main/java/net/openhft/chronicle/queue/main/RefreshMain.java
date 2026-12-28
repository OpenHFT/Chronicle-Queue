/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.main;

import net.openhft.chronicle.queue.impl.single.SingleChronicleQueue;
import net.openhft.chronicle.queue.impl.single.SingleChronicleQueueBuilder;
import net.openhft.chronicle.queue.impl.table.SingleTableStore;

import java.io.File;

public final class RefreshMain {

    /**
     * Call queue.refreshDirectoryListing() on the given queue directory
     *
     * @param args the directory
     */
    public static void main(String[] args) {
        final File path = new File(args[0]);
        // opening the queue creates its metadata, so don't do this for a directory which isn't a queue
        if (!path.isDirectory() || !hasQueueFiles(path)) {
            System.err.println("Path argument must be a queue directory");
            System.exit(1);
        }

        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(path).build()) {
            queue.refreshDirectoryListing();
        }
    }

    private static boolean hasQueueFiles(File path) {
        final String[] names = path.list((dir, name) ->
                name.endsWith(SingleChronicleQueue.SUFFIX) || name.endsWith(SingleTableStore.SUFFIX));
        return names != null && names.length > 0;
    }
}
