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
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.vidocq.tassis.core.TassisConnectionFactory;
import io.vidocq.tassis.interop.FaultProxy.Way;
import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * A consumer that fetches ahead, over a slow and chopped connection to Artemis: what recover,
 * rollback, stop, the removal of its listener and a cut leave, in which order (§6.2.7, §6.2.11,
 * §8.7). And a consumer much slower than what the broker sends.
 */
@Timeout(90)
class ArtemisFlowTest {

    private static final int PORT = Ports.free();
    private static final long SOON = 10_000;
    private static final int COUNT = 30;

    private static ArtemisBroker broker;

    private FaultProxy proxy;
    private String queue;

    @BeforeAll
    static void startBroker() throws Exception {
        broker = new ArtemisBroker(PORT, ArtemisBroker.inMemory(ArtemisBroker.acceptor(PORT, ""))).start();
    }

    @AfterAll
    static void stopBroker() throws Exception {
        broker.close();
    }

    @BeforeEach
    void startProxy() {
        proxy = new FaultProxy(PORT);
        queue = "flow-" + UUID.randomUUID();
    }

    @AfterEach
    void closeProxy() {
        proxy.close();
    }

    private TassisConnectionFactory factory(int prefetch) {
        return TassisConnectionFactory.fromUrl("tassis:amqp://127.0.0.1:" + proxy.port()).withPrefetch(prefetch);
    }

    /** Sends the numbered messages, then makes the connection slow and chopped. */
    private void fill(Connection connection, int count, int padding) throws JMSException {
        Session session = connection.createSession(Session.SESSION_TRANSACTED);
        MessageProducer producer = session.createProducer(session.createQueue(queue));
        for (int i = 0; i < count; i++) {
            producer.send(session.createTextMessage(i + ":" + "x".repeat(padding)));
        }
        session.commit();
        session.close();
        proxy.delay(Way.TO_CLIENT, 2);
        proxy.split(Way.TO_CLIENT, 97);
        proxy.delay(Way.TO_BROKER, 2);
        proxy.split(Way.TO_BROKER, 11);
    }

    private static int number(Message message) throws JMSException {
        String text = ((TextMessage) message).getText();
        return Integer.parseInt(text.substring(0, text.indexOf(':')));
    }

    private static List<Integer> receive(MessageConsumer consumer, int count) throws JMSException {
        List<Integer> numbers = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            Message message = consumer.receive(SOON);
            assertNotNull(message, "after " + numbers);
            numbers.add(number(message));
        }
        return numbers;
    }

    private static List<Integer> range(int from, int to) {
        return IntStream.range(from, to).boxed().toList();
    }

    private List<Integer> left() throws JMSException {
        List<Integer> numbers = new ArrayList<>();
        for (Message message : broker.drain(queue)) {
            numbers.add(number(message));
        }
        return numbers;
    }

    @ParameterizedTest
    @CsvSource({"1,recover", "8,recover", "100,recover", "1,rollback", "8,rollback", "100,rollback"})
    void whatIsGivenBackComesAgainFirstAndInOrder(int prefetch, String how) throws Exception {
        boolean transacted = how.equals("rollback");
        try (Connection connection = factory(prefetch).createConnection()) {
            fill(connection, COUNT, 200);
            Session session = connection
                    .createSession(transacted ? Session.SESSION_TRANSACTED : Session.CLIENT_ACKNOWLEDGE);
            MessageConsumer consumer = session.createConsumer(session.createQueue(queue));
            connection.start();
            assertEquals(range(0, 5), receive(consumer, 5));

            if (transacted) {
                session.rollback();
            } else {
                session.recover();
            }

            assertEquals(range(0, COUNT), receive(consumer, COUNT));
        }
    }

    @ParameterizedTest
    @CsvSource({"1", "8", "100"})
    void aStopAndAStartLoseNothingAndKeepTheOrder(int prefetch) throws Exception {
        try (Connection connection = factory(prefetch).createConnection()) {
            fill(connection, COUNT, 200);
            Session session = connection.createSession();
            MessageConsumer consumer = session.createConsumer(session.createQueue(queue));
            connection.start();
            assertEquals(range(0, 5), receive(consumer, 5));

            connection.stop();
            connection.start();

            assertEquals(range(5, COUNT), receive(consumer, COUNT - 5));
        }
    }

    @ParameterizedTest
    @CsvSource({"1", "8", "100"})
    void theRemovalOfAListenerLosesNothingAndKeepsTheOrder(int prefetch) throws Exception {
        try (Connection connection = factory(prefetch).createConnection()) {
            fill(connection, COUNT, 200);
            Session session = connection.createSession();
            MessageConsumer consumer = session.createConsumer(session.createQueue(queue));
            List<Integer> heard = new ArrayList<>();
            CountDownLatch five = new CountDownLatch(1);
            consumer.setMessageListener(message -> {
                try {
                    heard.add(number(message));
                    if (heard.size() == 5) {
                        consumer.setMessageListener(null);
                        five.countDown();
                    }
                } catch (JMSException e) {
                    throw new IllegalStateException(e);
                }
            });
            connection.start();
            assertTrue(five.await(SOON, TimeUnit.MILLISECONDS));

            assertEquals(range(0, 5), heard);
            assertEquals(range(5, COUNT), receive(consumer, COUNT - 5));
        }
    }

    @ParameterizedTest
    @CsvSource({"1", "8", "100"})
    void aCutLeavesInTheQueueWhatWasNotAcknowledged(int prefetch) throws Exception {
        try (Connection connection = factory(prefetch).createConnection()) {
            fill(connection, COUNT, 200);
            Session session = connection.createSession(Session.CLIENT_ACKNOWLEDGE);
            MessageConsumer consumer = session.createConsumer(session.createQueue(queue));
            connection.start();
            receive(consumer, 2);
            Message third = consumer.receive(SOON);
            third.acknowledge();
            receive(consumer, 2);
            // The acknowledgement must have arrived: it is not what is tried here.
            assertTrue(broker.awaitCount(queue, COUNT - 3, SOON), "queue holds " + broker.count(queue));

            proxy.cut();

            assertEquals(range(3, COUNT), left());
        }
    }

    /** Large messages trickled to a client that has asked for all of them, then cut. */
    @ParameterizedTest
    @CsvSource({"1", "200"})
    void aConsumerGivenUpWhileItLagsLosesNothing(int prefetch) throws Exception {
        try (Connection connection = factory(prefetch).createConnection()) {
            fill(connection, 100, 200_000);
            proxy.heal();
            proxy.delay(Way.TO_CLIENT, 20);
            proxy.split(Way.TO_CLIENT, 8_192);
            Session session = connection.createSession(Session.CLIENT_ACKNOWLEDGE);
            MessageConsumer consumer = session.createConsumer(session.createQueue(queue));
            connection.start();
            receive(consumer, 1);

            proxy.cut();

            Attempt after = Attempt.of(() -> consumer.receive(SOON));
            assertTrue(after.endsWithin(SOON), after.outcome());
            // With a prefetch, a message may be handed out of what had already arrived: not a loss.
            System.out.println("OBSERVED receive after the cut, prefetch " + prefetch + ": "
                    + (after.failure() == null ? (after.value() == null ? "null" : "a message") : after.outcome()));
            assertEquals(range(0, 100), left());
        }
    }
}
