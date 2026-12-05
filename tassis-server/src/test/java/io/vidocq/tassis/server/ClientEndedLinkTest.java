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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.vidocq.tassis.amqp.internal.messaging.Accepted;
import io.vidocq.tassis.amqp.internal.messaging.AmqpMessage;
import io.vidocq.tassis.amqp.internal.messaging.AmqpValue;
import io.vidocq.tassis.amqp.internal.security.SaslInit;
import io.vidocq.tassis.amqp.internal.security.SaslMechanisms;
import io.vidocq.tassis.amqp.internal.security.SaslOutcome;
import io.vidocq.tassis.amqp.internal.transactions.Coordinator;
import io.vidocq.tassis.amqp.internal.transactions.Declare;
import io.vidocq.tassis.amqp.internal.transactions.Declared;
import io.vidocq.tassis.amqp.internal.transport.AmqpError;
import io.vidocq.tassis.amqp.internal.transport.Attach;
import io.vidocq.tassis.amqp.internal.transport.Begin;
import io.vidocq.tassis.amqp.internal.transport.Close;
import io.vidocq.tassis.amqp.internal.transport.Detach;
import io.vidocq.tassis.amqp.internal.transport.Disposition;
import io.vidocq.tassis.amqp.internal.transport.Flow;
import io.vidocq.tassis.amqp.internal.transport.Frame;
import io.vidocq.tassis.amqp.internal.transport.Open;
import io.vidocq.tassis.amqp.internal.transport.ProtocolHeader;
import io.vidocq.tassis.amqp.internal.transport.Transfer;
import io.vidocq.tassis.amqp.internal.types.AmqpDecodeException;
import io.vidocq.tassis.amqp.internal.types.Binary;
import io.vidocq.tassis.amqp.internal.types.Symbol;
import io.vidocq.tassis.core.TassisConnectionFactory;
import jakarta.jms.Connection;
import jakarta.jms.IllegalStateException;
import jakarta.jms.JMSException;
import jakarta.jms.MessageConsumer;
import jakarta.jms.Message;
import jakarta.jms.MessageProducer;
import jakarta.jms.Session;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * What the client does when the broker ends a link of its own accord (part 2, §2.6.5), which
 * the server of Tassis does not do on demand: another broker may.
 */
@Timeout(20)
class ClientEndedLinkTest {

    private static final Symbol DELETED = Symbol.of("amqp:resource-deleted");

    /** Which link of the client the broker ends, once, when it is first used. */
    private enum Ends {
        CONSUMER, CONSUMER_WITHOUT_A_REASON, SENDER, COORDINATOR,
        /** The coordinator again, over the transaction asked for ahead, left unanswered. */
        COORDINATOR_BEFORE_DECLARING_AHEAD
    }

    private interface Client {
        void run(Connection connection) throws Exception;
    }

    @Test
    void everyReceiveOfAConsumerWhoseLinkTheBrokerEndedFails() throws Exception {
        against(Ends.CONSUMER, connection -> {
            CompletableFuture<JMSException> told = new CompletableFuture<>();
            connection.setExceptionListener(told::complete);
            Session session = connection.createSession();
            MessageConsumer consumer = session.createConsumer(session.createQueue("q"));
            connection.start();

            JMSException first = assertThrows(JMSException.class, consumer::receive);
            assertTrue(first.getMessage().contains("it was deleted"), first.getMessage());
            assertEquals(DELETED.toString(), first.getErrorCode());
            assertThrows(IllegalStateException.class, () -> consumer.receive(2_000));
            assertThrows(IllegalStateException.class, consumer::receiveNoWait);
            // The caller has been told: the connection has nothing wrong with it.
            assertFalse(told.isDone());
            assertDoesNotThrow(consumer::close);
        });
    }

    @Test
    void aBrokerThatGivesNoReasonStillEndsTheReceive() throws Exception {
        against(Ends.CONSUMER_WITHOUT_A_REASON, connection -> {
            Session session = connection.createSession();
            MessageConsumer consumer = session.createConsumer(session.createQueue("q"));
            connection.start();

            assertThrows(IllegalStateException.class, () -> consumer.receive(10_000));
        });
    }

    @Test
    void theExceptionListenerIsToldOfAListenerWhoseLinkTheBrokerEnded() throws Exception {
        against(Ends.CONSUMER, connection -> {
            Session session = connection.createSession();
            MessageConsumer consumer = session.createConsumer(session.createQueue("q"));
            CompletableFuture<JMSException> told = new CompletableFuture<>();
            CompletableFuture<Void> closed = new CompletableFuture<>();
            connection.setExceptionListener(problem -> {
                told.complete(problem);
                // What an application may do about it: must not wait for itself.
                try {
                    consumer.close();
                    closed.complete(null);
                } catch (JMSException e) {
                    closed.completeExceptionally(e);
                }
            });
            consumer.setMessageListener(message -> {
            });
            connection.start();

            JMSException problem = told.get(10, TimeUnit.SECONDS);
            assertTrue(problem.getMessage().contains("it was deleted"), problem.getMessage());
            closed.get(10, TimeUnit.SECONDS);
        });
    }

    @Test
    void theLinkMessagesAreSentByIsAttachedAgain() throws Exception {
        against(Ends.SENDER, connection -> {
            Session session = connection.createSession();
            MessageProducer producer = session.createProducer(session.createQueue("q"));

            Message lost = session.createTextMessage("lost with the link");
            assertThrows(JMSException.class, () -> producer.send(lost));
            producer.send(session.createTextMessage("by another link"));
        });
    }

    @Test
    void theLinkToTheCoordinatorIsAttachedAgain() throws Exception {
        against(Ends.COORDINATOR, connection -> {
            Session session = connection.createSession(Session.SESSION_TRANSACTED);
            MessageProducer producer = session.createProducer(session.createQueue("q"));
            producer.send(session.createTextMessage("one"));
            producer.send(session.createTextMessage("two"));
            assertThrows(JMSException.class, session::commit);

            producer.send(session.createTextMessage("one"));
            producer.send(session.createTextMessage("two"));
            session.commit();
        });
    }

    @Test
    void aTransactionAskedForAheadOnTheEndedLinkIsNotWaitedFor() throws Exception {
        CompletableFuture<Void> answered = new CompletableFuture<>();
        against(Ends.COORDINATOR_BEFORE_DECLARING_AHEAD, answered, connection -> {
            Session session = connection.createSession(Session.SESSION_TRANSACTED);
            MessageProducer producer = session.createProducer(session.createQueue("q"));
            producer.send(session.createTextMessage("one"));
            producer.send(session.createTextMessage("two"));
            session.commit();
            // The client has answered the detach: it knows the link is gone.
            answered.get(10, TimeUnit.SECONDS);

            producer.send(session.createTextMessage("three"));
            producer.send(session.createTextMessage("four"));
            session.commit();
        });
    }

    private static void against(Ends ends, Client client) throws Exception {
        against(ends, new CompletableFuture<>(), client);
    }

    /** @param answered completed when the client answers the end of a link */
    private static void against(Ends ends, CompletableFuture<Void> answered, Client client) throws Exception {
        try (ServerSocket listening = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
                ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            CompletableFuture<Void> broker = CompletableFuture.runAsync(() -> {
                try (Wire wire = new Wire(listening.accept())) {
                    serve(wire, ends, answered);
                } catch (Exception e) {
                    throw new java.lang.IllegalStateException(e);
                }
            }, executor);
            TassisConnectionFactory factory =
                    TassisConnectionFactory.fromUrl("tassis:amqp://localhost:" + listening.getLocalPort());
            try (Connection connection = factory.createConnection()) {
                client.run(connection);
            }
            broker.get(10, TimeUnit.SECONDS);
        }
    }

    /** Accepts all the client asks, but for ending one of its links once. */
    private static void serve(Wire wire, Ends ends, CompletableFuture<Void> answered) throws Exception {
        welcome(wire);
        AtomicBoolean ended = new AtomicBoolean();
        Long relay = null;
        Long coordinator = null;
        Long consumer = null;
        int declared = 0;
        while (true) {
            Frame frame = wire.next();
            Object body = frame.body();
            if (body instanceof Attach attach) {
                wire.send(new Attach(attach.name(), attach.handle(), !attach.role(), null, null, attach.source(),
                        attach.target(), null, null, attach.role() ? null : 0L, null, null, null, null));
                if (attach.role()) {
                    consumer = attach.handle();
                } else {
                    if (attach.target() instanceof Coordinator) {
                        coordinator = attach.handle();
                    } else {
                        relay = attach.handle();
                    }
                    wire.send(new Flow(0L, 1000L, 0L, 1000L, attach.handle(), 0L, 100L, null, null, null, null));
                }
            } else if (body instanceof Flow flow && consumer != null && consumer.equals(flow.handle())
                    && (ends == Ends.CONSUMER || ends == Ends.CONSUMER_WITHOUT_A_REASON)
                    && ended.compareAndSet(false, true)) {
                end(wire, consumer, ends != Ends.CONSUMER_WITHOUT_A_REASON);
            } else if (body instanceof Transfer transfer) {
                boolean toCoordinator = coordinator != null && coordinator == transfer.handle();
                Long link = toCoordinator ? coordinator : relay;
                boolean declare = toCoordinator && declares(frame);
                if (declare) {
                    declared++;
                }
                if (ends == Ends.COORDINATOR_BEFORE_DECLARING_AHEAD && declare && declared == 2
                        && ended.compareAndSet(false, true)) {
                    end(wire, link, true);
                } else if (ends == (toCoordinator ? Ends.COORDINATOR : Ends.SENDER) && ended.compareAndSet(false, true)) {
                    end(wire, link, true);
                } else {
                    Object state = declare ? new Declared(Binary.of(1)) : new Accepted();
                    wire.send(new Disposition(true, transfer.deliveryId(), null, true, state, null));
                }
            } else if (body instanceof Detach) {
                answered.complete(null);
            } else if (body instanceof Close) {
                wire.send(new Close(null));
                return;
            }
        }
    }

    /** Opens the connection and the session. */
    private static void welcome(Wire wire) throws Exception {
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
    }

    /** Whether a message to the coordinator asks for a transaction, rather than ends one. */
    private static boolean declares(Frame frame) throws AmqpDecodeException {
        return ((AmqpValue) AmqpMessage.decode(frame.payload().bytes()).body().get(0)).value() instanceof Declare;
    }

    private static void end(Wire wire, long handle, boolean saysWhy) throws IOException {
        wire.send(new Detach(handle, true, saysWhy ? new AmqpError(DELETED, "it was deleted", null) : null));
    }
}
