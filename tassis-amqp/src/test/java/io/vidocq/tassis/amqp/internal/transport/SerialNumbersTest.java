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
package io.vidocq.tassis.amqp.internal.transport;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;

/** The arithmetic of AMQP sequence numbers (part 2, §2.5.6, §2.6.7; RFC 1982). */
class SerialNumbersTest {

    private static final long MAX = 0xFFFF_FFFFL;

    @Test
    void addingWrapsAt2To32() {
        assertEquals(0L, SerialNumbers.add(MAX, 1));
        assertEquals(9L, SerialNumbers.add(MAX, 10));
        assertEquals(MAX - 1, SerialNumbers.add(MAX, MAX));
    }

    @Test
    void whatRemainsOfAGrantIsCountedAcrossTheWrap() {
        // granted from MAX, two used since: MAX and 0
        assertEquals(8L, SerialNumbers.remaining(MAX, 10, 1));
        assertEquals(0L, SerialNumbers.remaining(MAX, 1, 1));
        assertEquals(MAX - 1, SerialNumbers.remaining(MAX, MAX, 0));
        assertEquals(MAX, SerialNumbers.remaining(0, MAX, 0));
    }

    @Test
    void whatRemainsOfAGrantIsAUint() {
        // a peer ahead of what was really sent is not given more than a uint holds
        assertEquals(MAX, SerialNumbers.remaining(1, MAX, 0));
    }

    @Test
    void aRangeOfIdsMayCrossTheWrap() {
        TreeMap<Long, String> byId = new TreeMap<>();
        byId.put(MAX - 1, "before");
        byId.put(MAX, "last");
        byId.put(0L, "first");
        byId.put(1L, "after");
        assertEquals(List.of("last", "first"), List.copyOf(SerialNumbers.range(byId, MAX, 0).values()));
        assertEquals(List.of("first", "after"), List.copyOf(SerialNumbers.range(byId, 0, 1).values()));
    }

    /** A range that ends before it starts is refused as before: BUG.md T-028. */
    @Test
    void aBackwardsRangeIsNotTakenForAWrappedOne() {
        TreeMap<Long, String> byId = new TreeMap<>();
        assertThrows(IllegalArgumentException.class, () -> SerialNumbers.range(byId, 5, 3));
    }
}
