/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.core.Jvm;

import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;

/** Filters raw table-store entries into named-tailer positions, excluding replication bookkeeping. */
final class NamedTailerMetadata {
    static final String INDEX_PREFIX = "index.";
    private static final String LOCK_SUFFIX = ".lock";
    private static final String VERSION_SUFFIX = ".version";

    private NamedTailerMetadata() {
    }

    static NavigableMap<String, Long> selectNamedTailerIndexes(Map<String, Long> metadataIndexes) {
        final NavigableMap<String, Long> result = new TreeMap<>();
        metadataIndexes.forEach((namedTailer, index) -> {
            if (isInternalNamedTailerMetadata(metadataIndexes, namedTailer))
                return;
            result.put(namedTailer, index);
            if (hasMetadataShapedSuffix(namedTailer))
                Jvm.warn().on(SingleChronicleQueue.class,
                        "Named tailer id '" + namedTailer + "' uses a metadata-shaped suffix "
                                + "'.lock' or '.version'. It remains in this snapshot for safe retention; "
                                + "consider migrating its committed position to an unambiguous id.");
        });
        return result;
    }

    private static boolean isInternalNamedTailerMetadata(Map<String, Long> metadataIndexes,
                                                         String candidate) {
        final String suffix;
        if (candidate.endsWith(LOCK_SUFFIX))
            suffix = LOCK_SUFFIX;
        else if (candidate.endsWith(VERSION_SUFFIX))
            suffix = VERSION_SUFFIX;
        else
            return false;

        final String owner = candidate.substring(0, candidate.length() - suffix.length());
        if (!owner.startsWith(SingleChronicleQueue.REPLICATED_NAMED_TAILER_PREFIX)
                || !containsKeyIgnoreCase(metadataIndexes, owner))
            return false;

        // Older releases allowed a replicated tailer whose primary id collided with this record.
        // Its own lock and version records make that legacy registration distinguishable.
        return !containsKeyIgnoreCase(metadataIndexes, candidate + LOCK_SUFFIX)
                || !containsKeyIgnoreCase(metadataIndexes, candidate + VERSION_SUFFIX);
    }

    private static boolean containsKeyIgnoreCase(Map<String, Long> metadataIndexes, String candidate) {
        for (String persistedKey : metadataIndexes.keySet()) {
            if (persistedKey.equalsIgnoreCase(candidate))
                return true;
        }
        return false;
    }

    static boolean hasMetadataShapedSuffix(String value) {
        return endsWithIgnoreCase(value, LOCK_SUFFIX) || endsWithIgnoreCase(value, VERSION_SUFFIX);
    }

    private static boolean endsWithIgnoreCase(String value, String suffix) {
        return value != null
                && value.length() >= suffix.length()
                && value.regionMatches(true, value.length() - suffix.length(), suffix, 0, suffix.length());
    }
}
