/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue;

import net.openhft.chronicle.wire.WriteDocumentContext;
import org.jetbrains.annotations.Nullable;

/** A buffered write whose publication can be ordered independently of its notification. */
public interface BufferedWriteDocumentContext extends WriteDocumentContext {
    /**
     * Closes the document and returns the notification for the caller to run once on this
     * thread. A rollback or an already closed document returns null.
     */
    @Nullable Runnable closeAndGetNotification();
}
