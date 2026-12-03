/*
 * Copyright (c) 2026 Yann Blazart, Antoine Sabot-Durand and the Vidocq contributors
 *
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License 2.0 which is available at
 * https://www.eclipse.org/legal/epl-2.0/
 *
 * This Source Code may also be made available under the following Secondary
 * Licenses when the conditions for such availability set forth in the Eclipse
 * Public License, v. 2.0 are satisfied: GNU General Public License, version 2
 * or any later version, which is available at
 * https://www.gnu.org/licenses/old-licenses/gpl-2.0.html
 *
 * It is also made available under the European Union Public Licence v. 1.2,
 * which is available at
 * https://joinup.ec.europa.eu/collection/eupl/eupl-text-eupl-12
 *
 * SPDX-License-Identifier: EPL-2.0 OR EUPL-1.2 OR GPL-2.0-or-later
 */
package io.vidocq.tassis.core.internal.selector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.vidocq.tassis.core.internal.message.TassisMessage;
import jakarta.jms.InvalidSelectorException;
import jakarta.jms.JMSException;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * What a selector may cost (Jakarta Messaging 3.1 §3.8): whatever its text, it is accepted or
 * refused with {@code InvalidSelectorException}, and evaluated in a bounded time.
 */
class SelectorBoundsTest {

    private static final int DEEP = 100_000;

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {"(|TRUE|)", "'NOT '|TRUE|''", "'- '|x|' = 1'", "'+ '|x|' = 1'"})
    void aDeeplyNestedSelectorIsRefused(String opening, String core, String closing) {
        String closings = closing.equals(")") ? ")".repeat(DEEP) : closing;
        String text = opening.repeat(DEEP) + core + closings;

        assertThrows(InvalidSelectorException.class, () -> Selector.parse(text));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {"+|1", "*|1"})
    void aVeryLongArithmeticChainIsRefused(String operator, String operand) {
        String text = "x" + (operator + operand).repeat(DEEP) + " > 0";

        assertThrows(InvalidSelectorException.class, () -> Selector.parse(text));
    }

    @ParameterizedTest
    @CsvSource({"x = = ,''", "'',= 1", "JMS,' = 1'"})
    void theReasonOfARefusalIsShort(String before, String after) {
        String text = before + "a".repeat(DEEP) + after + " =";

        InvalidSelectorException refused = assertThrows(InvalidSelectorException.class, () -> Selector.parse(text));

        assertTrue(refused.getMessage().length() < 1_000);
    }

    @Test
    void aSelectorAsNestedAsAllowedIsEvaluated() throws Exception {
        TassisMessage message = new TassisMessage();
        message.setIntProperty("x", 1);

        assertTrue(Selector.parse("(".repeat(100) + "x = 1" + ")".repeat(100)).matches(message, 1));
        assertTrue(Selector.parse("x" + " + 1".repeat(100) + " = 101").matches(message, 1));
        assertThrows(InvalidSelectorException.class,
                () -> Selector.parse("(".repeat(101) + "x = 1" + ")".repeat(101)));
    }

    // What is side by side is not nested: a selector may list as many alternatives as it wants.
    @ParameterizedTest
    @CsvSource({"OR,1", "AND,2"})
    void aVeryLongListOfConditionsIsEvaluated(String operator, int expected) throws Exception {
        TassisMessage message = new TassisMessage();
        message.setIntProperty("x", expected);
        String term = " " + operator + " (x = " + expected + ")";

        assertTrue(Selector.parse("x = " + expected + term.repeat(DEEP)).matches(message, 1));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
        "abc|%|true", "''|%|true", "''|_|false", "abc|a%c|true", "abc|a%b|false", "aXbXc|%X_|true",
        "mississippi|%iss%ppi|true", "mississippi|%iss%ppx|false", "aaa|a%a%a%a|false", "ab|ab%%|true",
        "a.c|a.c|true", "abc|a.c|false", "a%c|a!%c|true", "abc|a!%c|false", "a_c|%!_%|true",
        "😀|_|true", "a😀b|a_b|true"
    })
    void aPatternMatchesAsItSays(String value, String pattern, boolean expected) throws Exception {
        TassisMessage message = new TassisMessage();
        message.setStringProperty("s", value);

        assertEquals(expected, Selector.parse("s LIKE '" + pattern + "' ESCAPE '!'").matches(message, 1));
    }

    @Test
    void aPatternWithManyWildcardsIsEvaluatedInABoundedTime() throws JMSException {
        TassisMessage message = new TassisMessage();
        message.setStringProperty("s", "a".repeat(200));
        Selector selector = Selector.parse("s LIKE '" + "%a".repeat(8) + "%b'");

        assertTimeoutPreemptively(Duration.ofSeconds(5), () -> assertFalse(selector.matches(message, 1)));
    }
}
