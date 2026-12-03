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

import io.vidocq.tassis.amqp.internal.types.UInt;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.NavigableMap;

/**
 * The arithmetic of transfer-ids, delivery-ids and delivery-counts: 32-bit serial numbers that
 * wrap at 2^32 (AMQP 1.0 part 2, §2.5.6, §2.6.7, §2.8.10; RFC 1982). They are held in a
 * {@code long}, always in 0..2^32-1.
 */
public final class SerialNumbers {

    private SerialNumbers() {
    }

    /** The serial number {@code count} after {@code serial}. */
    public static long add(long serial, long count) {
        return (serial + count) & UInt.MAX;
    }

    /**
     * What is left of a grant: the link-credit of a link (§2.6.7) or the incoming-window of a
     * session (§2.5.6), counted by the peer from {@code peerCount}, seen by whoever has
     * counted up to {@code ownCount}.
     *
     * @param peerCount the delivery-count or next-incoming-id the peer granted from
     * @param granted the link-credit or incoming-window, a uint
     * @param ownCount the delivery-count or next-outgoing-id of this end
     * @return between 0 and 2^32-1
     */
    public static long remaining(long peerCount, long granted, long ownCount) {
        // How far this end is past what the peer had seen: the signed distance of RFC 1982.
        long inFlight = (int) (ownCount - peerCount);
        return Math.clamp(granted - inFlight, 0, UInt.MAX);
    }

    /**
     * The entries of a map keyed by serial number from {@code first} to {@code last}, both
     * included, in the order of the range, which may cross the wrap. The map is not changed.
     *
     * @throws IllegalArgumentException if {@code last} is before {@code first}
     */
    public static <V> Map<Long, V> range(NavigableMap<Long, V> byId, long first, long last) {
        if (first > last && (int) (last - first) > 0) {
            Map<Long, V> wrapped = new LinkedHashMap<>(byId.tailMap(first, true));
            wrapped.putAll(byId.headMap(last, true));
            return wrapped;
        }
        return new LinkedHashMap<>(byId.subMap(first, true, last, true));
    }
}
