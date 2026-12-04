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
package io.vidocq.tassis.interop;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import io.vidocq.tassis.core.TassisConnectionFactory;
import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.Queue;
import jakarta.jms.QueueBrowser;
import jakarta.jms.Session;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The connection to Artemis frozen without being closed: no octet goes either way, and nothing
 * says so. Every blocking call must end and {@code close()} must return. The client gives a
 * silent broker up after twice its idle time-out, 120 s (part 2, §2.4.5), so these tests are
 * long: each call has a connection of its own and all are blocked at once.
 */
@Timeout(400)
class ArtemisFreezeTest {

    private static final int PORT = Ports.free();
    private static final int TLS_PORT = Ports.free();
    /** Twice the idle time-out of the client, and some. */
    private static final long GIVEN_UP = 150_000;

    private static ArtemisBroker broker;
    private static Path keyStore;
    private static TestCertificates certificate;

    @BeforeAll
    static void startBroker() throws Exception {
        keyStore = Files.createTempFile("tassis-freeze", ".p12");
        certificate = TestCertificates.issuedTo("localhost", keyStore);
        broker = new ArtemisBroker(PORT, ArtemisBroker.inMemory(ArtemisBroker.acceptor(PORT, ""),
                ArtemisBroker.acceptor(TLS_PORT, ";sslEnabled=true;keyStorePath=" + keyStore
                        + ";keyStoreType=PKCS12;keyStorePassword=" + TestCertificates.STORE_PASSWORD))).start();
    }

    @AfterAll
    static void stopBroker() throws Exception {
        broker.close();
        Files.deleteIfExists(keyStore);
    }

    /** One connection prepared before the freeze, and the call made on it during the freeze. */
    @FunctionalInterface
    private interface Scenario {
        Attempt.Action prepare(Connection connection, String name) throws Exception;
    }

    private static Map<String, Scenario> scenarios() {
        Map<String, Scenario> scenarios = new LinkedHashMap<>();
        scenarios.put("send", (connection, name) -> {
            Session session = connection.createSession();
            MessageProducer producer = session.createProducer(session.createQueue(name));
            return () -> producer.send(session.createTextMessage("x"));
        });
        scenarios.put("send of 8 MB", (connection, name) -> {
            Session session = connection.createSession();
            MessageProducer producer = session.createProducer(session.createQueue(name));
            return () -> producer.send(session.createTextMessage("x".repeat(8 << 20)));
        });
        scenarios.put("commit", (connection, name) -> {
            Session session = connection.createSession(Session.SESSION_TRANSACTED);
            MessageProducer producer = session.createProducer(session.createQueue(name));
            producer.send(session.createTextMessage("a"));
            producer.send(session.createTextMessage("b"));
            return session::commit;
        });
        scenarios.put("receive(1000)", (connection, name) -> {
            MessageConsumer consumer = consumer(connection, name);
            return () -> consumer.receive(1_000);
        });
        scenarios.put("receiveNoWait()", (connection, name) -> {
            MessageConsumer consumer = consumer(connection, name);
            return consumer::receiveNoWait;
        });
        scenarios.put("receive()", (connection, name) -> {
            MessageConsumer consumer = consumer(connection, name);
            return consumer::receive;
        });
        scenarios.put("createConsumer", (connection, name) -> {
            Session session = connection.createSession();
            Queue queue = session.createQueue(name);
            return () -> session.createConsumer(queue);
        });
        scenarios.put("createTemporaryQueue", (connection, name) -> {
            Session session = connection.createSession();
            return session::createTemporaryQueue;
        });
        scenarios.put("browse", (connection, name) -> {
            Session session = connection.createSession();
            QueueBrowser browser = session.createBrowser(session.createQueue(name));
            return browser::getEnumeration;
        });
        scenarios.put("consumer.close()", (connection, name) -> {
            MessageConsumer consumer = consumer(connection, name);
            return consumer::close;
        });
        scenarios.put("session.close()", (connection, name) -> {
            Session session = connection.createSession();
            session.createConsumer(session.createQueue(name));
            return session::close;
        });
        scenarios.put("connection.stop()", (connection, name) -> {
            consumer(connection, name);
            return connection::stop;
        });
        scenarios.put("connection.close()", (connection, name) -> {
            consumer(connection, name);
            return connection::close;
        });
        return scenarios;
    }

    private static MessageConsumer consumer(Connection connection, String name) throws JMSException {
        Session session = connection.createSession();
        MessageConsumer consumer = session.createConsumer(session.createQueue(name));
        connection.start();
        return consumer;
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void everyBlockingCallEndsOnAFrozenConnection(boolean tls) throws Exception {
        String transport = tls ? "TLS" : "clear";
        try (FaultProxy proxy = new FaultProxy(tls ? TLS_PORT : PORT)) {
            TassisConnectionFactory factory = tls
                    ? TassisConnectionFactory.fromUrl("tassis:amqps://localhost:" + proxy.port())
                            .withSslContext(certificate.client())
                    : TassisConnectionFactory.fromUrl("tassis:amqp://127.0.0.1:" + proxy.port());
            Map<String, Connection> connections = new LinkedHashMap<>();
            Map<String, Attempt.Action> calls = new LinkedHashMap<>();
            Map<String, CompletableFuture<JMSException>> told = new LinkedHashMap<>();
            for (Map.Entry<String, Scenario> scenario : scenarios().entrySet()) {
                Connection connection = factory.createConnection();
                CompletableFuture<JMSException> listener = new CompletableFuture<>();
                connection.setExceptionListener(listener::complete);
                connections.put(scenario.getKey(), connection);
                told.put(scenario.getKey(), listener);
                calls.put(scenario.getKey(),
                        scenario.getValue().prepare(connection, "freeze-" + UUID.randomUUID()));
            }
            calls.put("createConnection", () -> factory.createConnection().close());

            proxy.freeze();
            Map<String, Attempt> attempts = new LinkedHashMap<>();
            calls.forEach((name, call) -> attempts.put(name, Attempt.to(call)));

            long deadline = System.currentTimeMillis() + GIVEN_UP;
            List<String> blocked = new ArrayList<>();
            attempts.forEach((name, attempt) -> {
                if (!attempt.endsWithin(Math.max(1, deadline - System.currentTimeMillis()))) {
                    blocked.add(name);
                }
                System.out.println("OBSERVED frozen " + transport + " " + name + ": " + attempt.outcome());
            });
            // close() of what is left, and of what already failed.
            List<Attempt> closes = new ArrayList<>();
            connections.values().forEach(connection -> closes.add(Attempt.to(connection::close)));
            for (Attempt close : closes) {
                if (!close.endsWithin(30_000)) {
                    blocked.add("close() after the freeze");
                }
            }
            long unaware = told.entrySet().stream()
                    .filter(entry -> !entry.getKey().endsWith("close()") && !entry.getValue().isDone()).count();
            System.out.println("OBSERVED frozen " + transport + " exception listeners not told: " + unaware);

            assertEquals(List.of(), blocked);
        }
    }

    /**
     * {@code MessageConsumer.receive(long)}: the call "blocks until a message arrives, the timeout
     * expires, or this message consumer is closed".
     */
    @Disabled("BUG.md T-056")
    @Test
    void aReceiveWithATimeoutDoesNotOutlastItByMuchOnAFrozenConnection() throws Exception {
        try (FaultProxy proxy = new FaultProxy(PORT)) {
            TassisConnectionFactory factory = TassisConnectionFactory.fromUrl("tassis:amqp://127.0.0.1:" + proxy.port());
            Connection connection = factory.createConnection();
            MessageConsumer consumer = consumer(connection, "timeout-" + UUID.randomUUID());
            proxy.freeze();

            Attempt receive = Attempt.of(() -> consumer.receive(1_000));
            boolean inTime = receive.endsWithin(15_000);
            System.out.println("OBSERVED receive(1000) frozen, after 15 s: " + receive.outcome());
            proxy.cut();
            receive.endsWithin(10_000);

            assertNotNull(connection);
            assertEquals(true, inTime, "receive(1000) was still blocked after 15 s");
        }
    }

    /** The same with Apache Qpid JMS, as witness: recorded, not judged. */
    @Test
    void witnessReceiveWithATimeoutOnAFrozenConnection() throws Exception {
        try (FaultProxy proxy = new FaultProxy(PORT)) {
            Connection connection = new org.apache.qpid.jms.JmsConnectionFactory(
                    "amqp://127.0.0.1:" + proxy.port()).createConnection();
            MessageConsumer consumer = consumer(connection, "witness-" + UUID.randomUUID());
            proxy.freeze();

            Attempt receive = Attempt.of(() -> consumer.receive(1_000));
            receive.endsWithin(15_000);
            System.out.println("OBSERVED witness QPID receive(1000) frozen: " + receive.outcome());
            Attempt close = Attempt.to(connection::close);
            close.endsWithin(15_000);
            System.out.println("OBSERVED witness QPID close() frozen: " + close.outcome());
            proxy.cut();
        }
    }
}
