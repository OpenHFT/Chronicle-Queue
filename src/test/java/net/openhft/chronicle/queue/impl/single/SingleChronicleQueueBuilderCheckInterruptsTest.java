/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.queue.QueueTestCommon;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * The chronicle.queue.checkInterrupts system property, when set, overrides the programmatic setting.
 */
public class SingleChronicleQueueBuilderCheckInterruptsTest extends QueueTestCommon {
    private static final String PROPERTY = "chronicle.queue.checkInterrupts";
    private static final String DECOY = "test.checkInterrupts.decoy";

    private String savedProperty;

    @Before
    public void saveProperty() {
        savedProperty = System.getProperty(PROPERTY);
        System.clearProperty(PROPERTY);
        System.clearProperty(DECOY);
    }

    @After
    public void restoreProperty() {
        System.clearProperty(DECOY);
        if (savedProperty == null)
            System.clearProperty(PROPERTY);
        else
            System.setProperty(PROPERTY, savedProperty);
    }

    @Test
    public void programmaticSettingUsedWhenPropertyAbsent() {
        assertFalse(SingleChronicleQueueBuilder.single().checkInterrupts());
        assertTrue(SingleChronicleQueueBuilder.single().checkInterrupts(true).checkInterrupts());
        assertFalse(SingleChronicleQueueBuilder.single().checkInterrupts(false).checkInterrupts());
    }

    @Test
    public void propertyTrueOverridesProgrammaticFalse() {
        System.setProperty(PROPERTY, "true");
        assertTrue(SingleChronicleQueueBuilder.single().checkInterrupts());
        assertTrue(SingleChronicleQueueBuilder.single().checkInterrupts(false).checkInterrupts());
    }

    @Test
    public void propertyFalseOverridesProgrammaticTrue() {
        System.setProperty(PROPERTY, "false");
        assertFalse(SingleChronicleQueueBuilder.single().checkInterrupts(true).checkInterrupts());
    }

    @Test
    public void propertyYesAndEmptyOverrideProgrammaticFalse() {
        System.setProperty(PROPERTY, "yes");
        assertTrue(SingleChronicleQueueBuilder.single().checkInterrupts(false).checkInterrupts());
        System.setProperty(PROPERTY, "");
        assertTrue(SingleChronicleQueueBuilder.single().checkInterrupts(false).checkInterrupts());
    }

    @Test
    public void propertyValueMatchingKeyNameDoesNotOverride() {
        // Another property whose value happens to be the key name must not be mistaken for the key itself
        System.setProperty(DECOY, PROPERTY);
        assertTrue(SingleChronicleQueueBuilder.single().checkInterrupts(true).checkInterrupts());
    }
}
