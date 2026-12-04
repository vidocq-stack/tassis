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
package io.vidocq.tassis.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.vidocq.tassis.amqp.internal.transport.ProtocolHeader;
import io.vidocq.tassis.amqp.internal.types.AmqpDecodeException;
import java.io.IOException;
import java.net.SocketTimeoutException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The number of connections a server holds at once (BUG.md T-022). */
@Timeout(value = 30, unit = TimeUnit.SECONDS)
class ConnectionLimitTest {

    private static TassisServer.Builder server() {
        return TassisServer.forBroker("limit-" + UUID.randomUUID()).port(0);
    }

    /** Whether the server answers this client, rather than having closed on it. */
    private static boolean served(Wire wire) throws IOException, AmqpDecodeException {
        try {
            return ProtocolHeader.SASL.equals(wire.exchange(ProtocolHeader.SASL));
        } catch (SocketTimeoutException silent) {
            throw silent;
        } catch (IOException | AmqpDecodeException _) {
            return false;
        }
    }

    @Test
    void byDefaultTheServerHoldsNoMoreThan256Connections() throws Exception {
        List<Wire> clients = new ArrayList<>();
        try (TassisServer listening = server().start()) {
            for (int i = 0; i < 256; i++) {
                clients.add(new Wire(listening.port()));
            }
            assertTrue(served(clients.get(255)), "the 256th is served");
            try (Wire beyond = new Wire(listening.port())) {
                assertTrue(beyond.closedByServer(), "the 257th is closed");
            }
        } finally {
            for (Wire client : clients) {
                client.close();
            }
        }
    }

    @Test
    void aConnectionBeyondTheLimitIsClosedAndTheOthersStay() throws Exception {
        try (TassisServer listening = server().maxConnections(2).start();
                Wire first = new Wire(listening.port()).ready();
                Wire second = new Wire(listening.port())) {
            // The second has said nothing yet: it counts from the moment it is accepted.
            try (Wire third = new Wire(listening.port())) {
                assertTrue(third.closedByServer(), "the third is closed");
            }
            assertTrue(served(second), "the second is served");
            assertTrue(first.silent(), "the first is still open");
        }
    }

    @Test
    void theConnectionThatEndsLeavesItsPlace() throws Exception {
        try (TassisServer listening = server().maxConnections(1).start()) {
            try (Wire first = new Wire(listening.port())) {
                assertTrue(served(first));
            }
            // The server takes a moment to see that the first one is gone.
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            boolean admitted = false;
            while (!admitted && System.nanoTime() < deadline) {
                try (Wire next = new Wire(listening.port())) {
                    admitted = served(next);
                }
                if (!admitted) {
                    LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
                }
            }
            assertTrue(admitted, "no place was left");
        }
    }

    @Test
    void aServerHoldsAtLeastOneConnection() {
        TassisServer.Builder builder = server();
        assertThrows(IllegalArgumentException.class, () -> builder.maxConnections(0));
        assertEquals(builder, builder.maxConnections(1));
    }
}
