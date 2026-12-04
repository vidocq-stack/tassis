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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.vidocq.tassis.core.TassisConnectionFactory;
import io.vidocq.tassis.interop.FaultProxy.Way;
import io.vidocq.tassis.server.TassisServer;
import jakarta.jms.BytesMessage;
import jakarta.jms.Connection;
import jakarta.jms.JMSConsumer;
import jakarta.jms.JMSContext;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.QueueBrowser;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;
import jakarta.jms.TransactionRolledBackException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * The network faults against {@code TassisServer}. What the broker holds is read by a client of
 * the JVM, which the server and its faults do not concern.
 */
@Timeout(200)
class TassisServerFaultsTest {

    private static final long SOON = 10_000;
    private static final int MIB = 1 << 20;

    private TassisConnectionFactory direct;
    private TassisServer server;
    private FaultProxy proxy;
    private String brokerName;

    @BeforeEach
    void start() {
        brokerName = "faults-" + UUID.randomUUID();
        server = TassisServer.forBroker(brokerName).port(0).start();
        direct = new TassisConnectionFactory(brokerName);
        proxy = new FaultProxy(server.port());
    }

    @AfterEach
    void stop() {
        proxy.close();
        server.close();
    }

    private TassisConnectionFactory network(int prefetch) {
        return TassisConnectionFactory.fromUrl("tassis:amqp://127.0.0.1:" + proxy.port()).withPrefetch(prefetch);
    }

    private List<Message> browse(String queue) throws JMSException {
        try (JMSContext context = direct.createContext();
                QueueBrowser browser = context.createBrowser(context.createQueue(queue))) {
            List<Message> messages = new ArrayList<>();
            for (Object message : Collections.list(browser.getEnumeration())) {
                messages.add((Message) message);
            }
            return messages;
        }
    }

    /** Takes everything a queue holds, waiting for what is on its way back. */
    private int drain(String queue, int expected, long millis) {
        try (JMSContext context = direct.createContext()) {
            JMSConsumer consumer = context.createConsumer(context.createQueue(queue));
            int count = 0;
            while (count < expected && consumer.receive(millis) != null) {
                count++;
            }
            return count;
        }
    }

    /** Server limit: 64 MiB may wait to be written to one client, which is then given up. */
    @Test
    void aClientThatStopsReadingIsGivenUpAndItsMessagesAreKept() throws Exception {
        try (JMSContext context = direct.createContext()) {
            for (int i = 0; i < 120; i++) {
                context.createProducer().send(context.createQueue("slow"), new byte[MIB]);
            }
        }
        try (Connection connection = network(200).createConnection()) {
            Session session = connection.createSession(Session.CLIENT_ACKNOWLEDGE);
            MessageConsumer consumer = session.createConsumer(session.createQueue("slow"));
            connection.start();
            proxy.freeze(Way.TO_CLIENT);
            Attempt receive = Attempt.of(() -> consumer.receive(SOON));

            // Nobody competes with the server for the queue until it has had the time to take
            // the messages and to give the client up: long before the idle time-out, so it is
            // the pending octets that end the connection, and the proxy is not cut yet.
            Thread.sleep(15_000);
            int back = 0;
            int redelivered = 0;
            try (JMSContext context = direct.createContext()) {
                JMSConsumer reader = context.createConsumer(context.createQueue("slow"));
                for (Message message = reader.receive(5_000); message != null; message = reader.receive(1_000)) {
                    back++;
                    redelivered += message.getJMSRedelivered() ? 1 : 0;
                }
            }
            proxy.cut();

            assertTrue(receive.endsWithin(SOON), receive.outcome());
            System.out.println("OBSERVED slow consumer: " + back + " of 120 back, " + redelivered
                    + " of them redelivered; receive " + receive.outcome());
            assertEquals(120, back);
            assertTrue(redelivered > 0, "the server had delivered none to the client: nothing was tried");
        }
    }

    /** Part 2, §2.4.5: a peer silent for twice the idle time-out is given up. */
    @Test
    void aFrozenClientIsGivenUpAndItsMessagesComeBack() throws Exception {
        try (JMSContext context = direct.createContext()) {
            context.createProducer().send(context.createQueue("frozen"), "held");
        }
        try (Connection connection = network(1).createConnection()) {
            Session session = connection.createSession(Session.CLIENT_ACKNOWLEDGE);
            MessageConsumer consumer = session.createConsumer(session.createQueue("frozen"));
            connection.start();
            assertNotNull(consumer.receive(SOON));
            proxy.freeze();
            long frozen = System.nanoTime();

            assertEquals(1, drain("frozen", 1, 140_000));
            System.out.println("OBSERVED frozen client given up by the server after "
                    + (System.nanoTime() - frozen) / 1_000_000 + " ms");
            proxy.cut();
        }
    }

    /** Server limit: a message of at most 16 MiB. One octet either side, found by bisection. */
    @Test
    void theLargestMessageIsAcceptedAndOneOctetMoreIsRefusedClearly() throws Exception {
        int accepted = 16 * MIB - 2_000;
        int refused = 16 * MIB + 1;
        String refusal = null;
        // A connection for each size: the server ends the one whose message it refuses.
        while (refused - accepted > 1) {
            int size = (accepted + refused) >>> 1;
            try (Connection connection = network(1).createConnection()) {
                Session session = connection.createSession();
                BytesMessage message = session.createBytesMessage();
                message.writeBytes(new byte[size]);
                try {
                    session.createProducer(session.createQueue("large")).send(message);
                    MessageConsumer consumer = session.createConsumer(session.createQueue("large"));
                    connection.start();
                    Message back = consumer.receive(SOON);
                    assertNotNull(back, "size " + size);
                    assertArrayEquals(new byte[size], back.getBody(byte[].class));
                    accepted = size;
                } catch (JMSException e) {
                    refused = size;
                    refusal = e.getMessage();
                }
            }
        }
        System.out.println("OBSERVED message limit: body of " + accepted + " accepted, of " + refused
                + " refused with " + refusal);
        assertEquals(accepted + 1, refused);
        assertNotNull(refusal);
        assertTrue(refusal.contains("message-size-exceeded"), refusal);
        assertEquals(List.of(), browse("large"));
    }

    @Test
    void bodiesAroundTheFrameBoundaryComeBackAsSent() throws Exception {
        try (Connection connection = network(1).createConnection()) {
            Session session = connection.createSession();
            MessageProducer producer = session.createProducer(session.createQueue("frame"));
            MessageConsumer consumer = session.createConsumer(session.createQueue("frame"));
            connection.start();
            for (int size = 256 * 1024 - 400; size <= 256 * 1024 + 1; size++) {
                byte[] body = new byte[size];
                body[size - 1] = 7;
                BytesMessage message = session.createBytesMessage();
                message.writeBytes(body);
                producer.send(message);
                Message back = consumer.receive(SOON);
                assertNotNull(back, "size " + size);
                assertArrayEquals(body, back.getBody(byte[].class), "size " + size);
            }
        }
    }

    @RepeatedTest(5)
    void whatTheClientsWereToldHoldsAfterTheServerClosed() throws Exception {
        TassisConnectionFactory factory = TassisConnectionFactory.fromUrl("tassis:amqp://127.0.0.1:" + server.port());
        Set<String> sent = ConcurrentHashMap.newKeySet();
        Set<String> committed = ConcurrentHashMap.newKeySet();
        Set<String> rolledBack = ConcurrentHashMap.newKeySet();
        List<Attempt> clients = new ArrayList<>();
        for (int c = 0; c < 4; c++) {
            int client = c;
            clients.add(Attempt.to(() -> {
                try (Connection connection = factory.createConnection()) {
                    Session session = connection.createSession();
                    MessageProducer producer = session.createProducer(session.createQueue("closing"));
                    for (int i = 0;; i++) {
                        producer.send(session.createTextMessage("s" + client + "-" + i));
                        sent.add("s" + client + "-" + i);
                    }
                }
            }));
            clients.add(Attempt.to(() -> {
                try (Connection connection = factory.createConnection()) {
                    Session session = connection.createSession(Session.SESSION_TRANSACTED);
                    MessageProducer producer = session.createProducer(session.createQueue("closing"));
                    for (int i = 0;; i++) {
                        String pair = "t" + client + "-" + i;
                        producer.send(session.createTextMessage(pair + ":a"));
                        producer.send(session.createTextMessage(pair + ":b"));
                        try {
                            session.commit();
                            committed.add(pair);
                        } catch (TransactionRolledBackException e) {
                            rolledBack.add(pair);
                            throw e;
                        }
                    }
                }
            }));
            clients.add(Attempt.to(() -> {
                while (true) {
                    factory.createConnection().close();
                }
            }));
        }
        Thread.sleep(500);

        Attempt closing = Attempt.to(server::close);

        assertTrue(closing.endsWithin(15_000), closing.outcome());
        for (Attempt client : clients) {
            assertTrue(client.endsWithin(15_000), client.outcome());
            assertTrue(client.failure() instanceof JMSException, client.outcome());
        }
        Set<String> found = new HashSet<>();
        for (Message message : browse("closing")) {
            found.add(((TextMessage) message).getText());
        }
        List<String> lost = new ArrayList<>(sent.stream().filter(body -> !found.contains(body)).toList());
        committed.stream().filter(pair -> !found.contains(pair + ":a") || !found.contains(pair + ":b"))
                .forEach(lost::add);
        List<String> halves = found.stream().filter(body -> body.startsWith("t"))
                .map(body -> body.substring(0, body.indexOf(':')))
                .filter(pair -> found.contains(pair + ":a") != found.contains(pair + ":b")).toList();
        List<String> lied = rolledBack.stream().filter(pair -> found.contains(pair + ":a")).toList();
        System.out.println("OBSERVED server close: sent " + sent.size() + ", committed " + committed.size()
                + ", reported rolled back " + rolledBack.size() + " of which present " + lied.size() + ", lost "
                + lost.size() + ", half commits " + halves.size());
        assertEquals(List.of(), lost);
        assertEquals(List.of(), halves);
        assertEquals(List.of(), lied, "§6.2.7: reported as rolled back, and there");
    }
}
