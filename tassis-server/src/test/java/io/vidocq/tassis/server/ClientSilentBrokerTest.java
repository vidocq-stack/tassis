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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.vidocq.tassis.amqp.internal.messaging.AmqpMessage;
import io.vidocq.tassis.amqp.internal.messaging.AmqpValue;
import io.vidocq.tassis.amqp.internal.transport.Attach;
import io.vidocq.tassis.amqp.internal.transport.Flow;
import io.vidocq.tassis.amqp.internal.transport.Frame;
import io.vidocq.tassis.amqp.internal.transport.Transfer;
import io.vidocq.tassis.amqp.internal.types.Binary;
import io.vidocq.tassis.core.TassisConnectionFactory;
import jakarta.jms.Connection;
import jakarta.jms.MessageConsumer;
import jakarta.jms.Session;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * A consumer of a broker that no longer answers though the connection stands: it attaches, and
 * then says nothing of a drain or a detach. {@code receive(long)} blocks until a message
 * arrives, the time-out expires or the consumer is closed: not until the connection is given up.
 */
@Timeout(30)
class ClientSilentBrokerTest {

    private static final byte[] MESSAGE = AmqpMessage.ofBody(new AmqpValue("late")).encode();

    private interface Use {
        void of(MessageConsumer consumer, CompletableFuture<Void> answer) throws Exception;
    }

    @Test
    void aReceiveWithATimeOutEnds() throws Exception {
        against((consumer, answer) -> assertNull(consumer.receive(100)));
    }

    @Test
    void aReceiveWithoutWaitingEnds() throws Exception {
        against((consumer, answer) -> assertNull(consumer.receiveNoWait()));
    }

    @Test
    void aConsumerCloses() throws Exception {
        against((consumer, answer) -> assertDoesNotThrow(consumer::close));
    }

    @Test
    void aConsumerClosedByAnInterruptedThreadLeavesItInterrupted() throws Exception {
        against((consumer, answer) -> {
            Thread.currentThread().interrupt();
            consumer.close();
            assertTrue(Thread.interrupted());
        });
    }

    @Test
    void whatTheBrokerSendsLateIsReceivedNext() throws Exception {
        against((consumer, answer) -> {
            assertNull(consumer.receive(100));
            answer.complete(null);
            assertNotNull(consumer.receive(10_000));
        });
    }

    /** Runs a test on a consumer, then cuts the connection: the broker never closes it. */
    private static void against(Use use) throws Exception {
        CompletableFuture<Void> answer = new CompletableFuture<>();
        CompletableFuture<Socket> accepted = new CompletableFuture<>();
        try (ServerSocket listening = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
                ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            executor.submit(() -> {
                Socket socket = listening.accept();
                accepted.complete(socket);
                try (Wire wire = new Wire(socket)) {
                    serve(wire, answer, executor);
                }
                return null;
            });
            Connection connection = TassisConnectionFactory
                    .fromUrl("tassis:amqp://localhost:" + listening.getLocalPort()).createConnection();
            try {
                Session session = connection.createSession();
                MessageConsumer consumer = session.createConsumer(session.createQueue("silent"));
                connection.start();
                // Apart, and with a limit: what waits for the broker does not heed an interrupt.
                executor.submit(() -> {
                    use.of(consumer, answer);
                    return null;
                }).get(20, TimeUnit.SECONDS);
            } finally {
                accepted.join().close();
                // What still waits to answer is let go: the executor waits for it.
                answer.cancel(false);
                closeQuietly(connection);
            }
        }
    }

    private static void closeQuietly(Connection connection) {
        try {
            connection.close();
        } catch (jakarta.jms.JMSException _) {
            // The connection was cut on purpose.
        }
    }

    /** Answers attaches, and sends one message for the first credit once told to. */
    private static void serve(Wire wire, CompletableFuture<Void> answer, ExecutorService executor)
            throws Exception {
        wire.openAsBroker();
        boolean asked = false;
        while (true) {
            Frame frame;
            try {
                frame = wire.next();
            } catch (SocketTimeoutException _) {
                // The client says nothing for a while: the broker stays.
                continue;
            }
            if (frame.body() instanceof Attach attach) {
                wire.send(new Attach(attach.name(), attach.handle(), !attach.role(), null, null, attach.source(),
                        attach.target(), null, null, attach.role() ? 0L : null, null, null, null, null));
                if (!attach.role()) {
                    wire.send(new Flow(0L, 1000L, 0L, 1000L, attach.handle(), 0L, 100L, null, null, null, null));
                }
            } else if (frame.body() instanceof Flow flow && flow.handle() != null && !asked) {
                asked = true;
                executor.submit(() -> {
                    answer.join();
                    wire.send(Frame.amqp(0, new Transfer(flow.handle(), 0L, Binary.of(0), 0L, false, false, null,
                            null, null, null, null), Binary.wrap(MESSAGE)));
                    return null;
                });
            }
            // A detach is answered by nothing: the broker is silent.
        }
    }
}
