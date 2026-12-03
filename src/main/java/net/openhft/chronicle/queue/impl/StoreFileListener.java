/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl;

import java.io.File;

/**
 * The {@code StoreFileListener} interface provides a mechanism for receiving notifications when a store file is
 * acquired or released by an appender or tailer. Each notification describes one user of the file.
 *
 * <p>The interface provides a default method for determining if the listener is active, and methods for handling
 * file acquisition and release events. It also defines a {@code NO_OP} listener that performs no actions.
 *
 * <p>Listeners implementing this interface may be notified asynchronously when files are acquired or released.
 */
@FunctionalInterface
public interface StoreFileListener {
    @Deprecated(/* use StoreFileListener.noOp() instead, to be removed in x.29 */)
    StoreFileListener NO_OP = StoreFileListeners.NO_OP;

    /**
     * @return a no-op StoreFileListener, which does nothing when files are acquired or released.
     */
    static StoreFileListener noOp() {
        return StoreFileListeners.NO_OP;
    }

    /**
     * @return true if this should be scheduled as a background callback, of false if ignored
     */
    default boolean isActive() {
        return true;
    }

    /**
     * Called when a file is acquired.
     *
     * <p>This method is called asynchronously when a store file is acquired for use, allowing for any
     * necessary handling of the file acquisition event. By default, this method does nothing.
     *
     * @param cycle the cycle associated with the acquired file.
     * @param file the {@link File} object representing the acquired file.
     */
    default void onAcquired(int cycle, File file) {

    }

    /**
     * Called when an appender or tailer releases its use of a cycle file.
     * Other users may still have the file open. For example, a tailer can release the
     * current cycle while an appender continues to write to it. A file can trigger
     * multiple callbacks. Determine retention separately before moving or deleting it.
     *
     * @param cycle the cycle associated with the released file.
     * @param file the {@link File} object representing the released file.
     */
    void onReleased(int cycle, File file);
}
