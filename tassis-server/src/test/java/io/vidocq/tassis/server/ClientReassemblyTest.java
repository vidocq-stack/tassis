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
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import io.vidocq.tassis.amqp.internal.messaging.AmqpMessage;
import io.vidocq.tassis.amqp.internal.security.SaslInit;
import io.vidocq.tassis.amqp.internal.security.SaslMechanisms;
import io.vidocq.tassis.amqp.internal.security.SaslOutcome;
import io.vidocq.tassis.amqp.internal.transport.Attach;
import io.vidocq.tassis.amqp.internal.transport.Begin;
import io.vidocq.tassis.amqp.internal.transport.Flow;
import io.vidocq.tassis.amqp.internal.transport.Frame;
import io.vidocq.tassis.amqp.internal.transport.Open;
import io.vidocq.tassis.amqp.internal.transport.ProtocolHeader;
import io.vidocq.tassis.amqp.internal.transport.Transfer;
import io.vidocq.tassis.amqp.internal.messaging.AmqpValue;
import io.vidocq.tassis.amqp.internal.types.Binary;
import io.vidocq.tassis.amqp.internal.types.Symbol;
import io.vidocq.tassis.core.TassisConnectionFactory;
import jakarta.jms.JMSConsumer;
import jakarta.jms.JMSContext;
import jakarta.jms.JMSRuntimeException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * How the client puts a delivery back together (part 2, §2.7.5), against a broker that sends
 * the frames each test says: the server of Tassis never aborts a delivery, another may.
 */
class ClientReassemblyTest {

    /** What the broker sends once the client has granted its first credit. */
    private interface Script {
        void run(Wire wire, long handle) throws Exception;
    }

    private static final byte[] OCTETS = AmqpMessage.ofBody(new AmqpValue("the next one")).encode();

    @Test
    void anAbortedTransferThatStillSaysMoreIsDiscardedAndUsesItsCredit() throws Exception {
        String received = receiveFrom((wire, handle) -> {
            wire.send(Frame.amqp(0, transfer(handle, 0L, true, null), Binary.wrap(Arrays.copyOf(OCTETS, 4))));
            wire.send(transfer(handle, 0L, true, true));
            // The aborted delivery used the credit there was: the client grants another.
            Flow again = wire.expect(Flow.class);
            assertEquals(1L, again.deliveryCount());
            assertEquals(1L, again.linkCredit());
            wire.send(Frame.amqp(0, transfer(handle, 1L, false, null), Binary.wrap(OCTETS)));
        });

        assertEquals("the next one", received);
    }

    @Test
    void aContinuationWithAnotherDeliveryIdEndsTheConnection() {
        assertThrows(JMSRuntimeException.class, () -> receiveFrom((wire, handle) -> {
            wire.send(Frame.amqp(0, transfer(handle, 1L, true, null), Binary.wrap(Arrays.copyOf(OCTETS, 4))));
            wire.send(Frame.amqp(0, transfer(handle, 2L, false, null),
                    Binary.wrap(Arrays.copyOfRange(OCTETS, 4, OCTETS.length))));
        }));
    }

    @Test
    void aContinuationMayLeaveItsDeliveryIdOut() throws Exception {
        String received = receiveFrom((wire, handle) -> {
            wire.send(Frame.amqp(0, transfer(handle, 0L, true, null), Binary.wrap(Arrays.copyOf(OCTETS, 4))));
            wire.send(Frame.amqp(0, transfer(handle, null, false, null),
                    Binary.wrap(Arrays.copyOfRange(OCTETS, 4, OCTETS.length))));
        });

        assertEquals("the next one", received);
    }

    private static Transfer transfer(long handle, Long deliveryId, Boolean more, Boolean aborted) {
        return new Transfer(handle, deliveryId, deliveryId == null ? null : Binary.of(deliveryId.intValue()), 0L,
                false, more, null, null, null, aborted, null);
    }

    /** The body of what a consumer receives from a broker that follows the script. */
    private static String receiveFrom(Script script) throws Exception {
        try (ServerSocket listening = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
                ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            CompletableFuture<Void> done = new CompletableFuture<>();
            CompletableFuture<Void> broker = CompletableFuture.runAsync(() -> {
                try (Wire wire = new Wire(listening.accept())) {
                    script.run(wire, welcome(wire));
                    // The connection stays until the client has what it came for.
                    done.get(20, TimeUnit.SECONDS);
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            }, executor);
            TassisConnectionFactory factory =
                    TassisConnectionFactory.fromUrl("tassis:amqp://localhost:" + listening.getLocalPort());
            try {
                return assertTimeoutPreemptively(Duration.ofSeconds(20), () -> {
                    JMSContext context = factory.createContext();
                    JMSConsumer consumer = context.createConsumer(context.createQueue("q"));
                    String body = consumer.receiveBody(String.class, 10_000);
                    done.complete(null);
                    broker.join();
                    context.close();
                    return body;
                });
            } finally {
                done.complete(null);
            }
        }
    }

    /** Opens the connection and attaches the links; returns the handle of the consumer, once it has credit. */
    private static long welcome(Wire wire) throws Exception {
        assertEquals(ProtocolHeader.SASL, wire.header());
        wire.write(ProtocolHeader.SASL.octets());
        wire.send(Frame.sasl(new SaslMechanisms(List.of(Symbol.of("ANONYMOUS")))));
        wire.expect(SaslInit.class);
        wire.send(Frame.sasl(new SaslOutcome(0, null)));
        assertEquals(ProtocolHeader.AMQP, wire.header());
        wire.write(ProtocolHeader.AMQP.octets());
        wire.expect(Open.class);
        wire.expect(Begin.class);
        wire.send(new Open("broker", null, Wire.MAX_FRAME_SIZE, 0, null, null, null,
                List.of(Symbol.of("ANONYMOUS-RELAY")), null, null));
        wire.send(new Begin(0, 0L, 1000L, 1000L, null, null, null, null));
        Long consumer = null;
        while (true) {
            Object body = wire.next().body();
            if (body instanceof Attach attach) {
                // The other end of the link: it sends what the client receives by.
                wire.send(new Attach(attach.name(), attach.handle(), !attach.role(), null, null, attach.source(),
                        attach.target(), null, null, attach.role() ? null : 0L, null, null, null, null));
                if (attach.role()) {
                    consumer = attach.handle();
                }
            } else if (body instanceof Flow flow && consumer != null && consumer.equals(flow.handle())) {
                return consumer;
            }
        }
    }
}
