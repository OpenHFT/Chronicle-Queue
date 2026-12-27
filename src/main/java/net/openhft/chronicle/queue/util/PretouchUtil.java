/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.util;

import net.openhft.chronicle.core.Jvm;
import net.openhft.chronicle.core.threads.EventHandler;
import net.openhft.chronicle.core.util.ObjectUtils;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.impl.single.Pretoucher;
import net.openhft.chronicle.queue.impl.single.SingleChronicleQueue;
import net.openhft.chronicle.queue.impl.single.SingleChronicleQueueBuilder;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Utility class for creating {@link Pretoucher} and {@link EventHandler} instances.
 * <p>
 * This class provides a factory-based mechanism to support both enterprise and non-enterprise pretoucher functionality.
 * If enterprise features are available, it attempts to load the enterprise implementation, otherwise, it falls back
 * to a basic implementation whose {@link #createPretoucher(ChronicleQueue)} throws
 * {@link UnsupportedOperationException}.
 */
public final class PretouchUtil {
    private static final String ENTERPRISE_PRETOUCH_UTIL =
            "software.chronicle.enterprise.queue.pretoucher.EnterprisePretouchUtil";
    private static final PretoucherFactory INSTANCE;

    static {
        PretoucherFactory instance;
        try {
            final Class<?> clazz = Class.forName(ENTERPRISE_PRETOUCH_UTIL);
            instance = (PretoucherFactory) ObjectUtils.newInstance(clazz);
            assert SingleChronicleQueueBuilder.areEnterpriseFeaturesAvailable();
        } catch (ClassNotFoundException absent) {
            instance = new PretouchFactoryEmpty(null);
            SingleChronicleQueueBuilder.onlyAvailableInEnterprise("Pretoucher");
        } catch (Exception | LinkageError incompatible) {
            Jvm.warn().on(PretouchUtil.class,
                    "Pretoucher factory " + ENTERPRISE_PRETOUCH_UTIL
                            + " is present but could not be loaded; pretouching is unavailable",
                    incompatible);
            instance = new PretouchFactoryEmpty(incompatible);
        }
        INSTANCE = instance;
    }

    /**
     * Creates an {@link EventHandler} for the given {@link ChronicleQueue}.
     *
     * @param queue The {@link ChronicleQueue} instance
     * @return A new {@link EventHandler} for the specified queue
     */
    public static EventHandler createEventHandler(@NotNull final ChronicleQueue queue) {
        return INSTANCE.createEventHandler((SingleChronicleQueue) queue);
    }

    /**
     * Creates a {@link Pretoucher} for the given {@link ChronicleQueue}.
     *
     * @param queue The {@link ChronicleQueue} instance
     * @return A new {@link Pretoucher} for the specified queue
     * @throws UnsupportedOperationException if Chronicle Queue Enterprise is not available
     */
    public static Pretoucher createPretoucher(@NotNull final ChronicleQueue queue) {
        return INSTANCE.createPretoucher((SingleChronicleQueue) queue);
    }

    /**
     * Fallback factory class for non-enterprise environments.
     * <p>
     * Provides basic implementations for creating {@link EventHandler} and {@link Pretoucher} when enterprise features
     * are not available.
     */
    private static final class PretouchFactoryEmpty implements PretoucherFactory {
        @Nullable
        private final Throwable cause;

        private PretouchFactoryEmpty(@Nullable final Throwable cause) {
            this.cause = cause;
        }

        /**
         * Returns a no-op {@link EventHandler} that does nothing.
         *
         * @param queue The {@link SingleChronicleQueue} instance
         * @return A no-op {@link EventHandler}
         */
        @Override
        public EventHandler createEventHandler(@NotNull final SingleChronicleQueue queue) {
            return () -> false;
        }

        /**
         * Pretouching requires Chronicle Queue Enterprise.
         *
         * @param queue The {@link SingleChronicleQueue} instance
         * @throws UnsupportedOperationException always
         */
        @Override
        public Pretoucher createPretoucher(@NotNull final SingleChronicleQueue queue) {
            if (cause == null)
                throw new UnsupportedOperationException(
                        "Pretoucher requires Chronicle Queue Enterprise, which is not available");
            throw new UnsupportedOperationException(
                    "Pretoucher requires Chronicle Queue Enterprise, which could not be loaded", cause);
        }
    }
}
