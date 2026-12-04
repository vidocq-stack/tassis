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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.vidocq.tassis.amqp.internal.messaging.Accepted;
import io.vidocq.tassis.amqp.internal.messaging.AmqpMessage;
import io.vidocq.tassis.amqp.internal.messaging.AmqpValue;
import io.vidocq.tassis.amqp.internal.messaging.Header;
import io.vidocq.tassis.amqp.internal.transport.Disposition;
import io.vidocq.tassis.core.TassisBroker;
import io.vidocq.tassis.core.TassisConnectionFactory;
import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import jakarta.jms.JMSSecurityException;
import jakarta.jms.JMSSecurityRuntimeException;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.Queue;
import jakarta.jms.Session;
import jakarta.jms.TemporaryQueue;
import jakarta.jms.TemporaryTopic;
import jakarta.jms.Topic;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** What the network changes in the behaviour of the in-VM broker (BUG.md T-040 to T-044, T-048, T-049, T-053). */
@Timeout(value = 20, unit = TimeUnit.SECONDS)
class NetworkEdgeSemanticsTest {

    private final String broker = "edge-" + UUID.randomUUID();
    private TassisServer server;
    private TassisConnectionFactory network;

    @BeforeEach
    void start() {
        server = TassisServer.forBroker(broker).port(0).start();
        network = TassisConnectionFactory.fromUrl("tassis:amqp://127.0.0.1:" + server.port());
    }

    @AfterEach
    void stop() {
        server.close();
    }

    /** Session.unsubscribe, §8.3.5: refused while a message received from it is not acknowledged. */
    @Test
    void unsubscribeIsRefusedWhileAMessageIsNotAcknowledged() throws JMSException {
        assertUnsubscribeRefused(Session.CLIENT_ACKNOWLEDGE);
    }

    /** Session.unsubscribe, §8.3.5: refused while a message received from it is in a pending transaction. */
    @Test
    void unsubscribeIsRefusedWhileAMessageIsInAPendingTransaction() throws JMSException {
        assertUnsubscribeRefused(Session.SESSION_TRANSACTED);
    }

    /** §8.3.5: once the message is acknowledged, the refused unsubscribe succeeds. */
    @Test
    void unsubscribeSucceedsOnceTheMessageIsAcknowledged() throws JMSException {
        try (Connection connection = network.createConnection(); Connection sender = network.createConnection()) {
            connection.setClientID("client");
            connection.start();
            Session session = connection.createSession(Session.CLIENT_ACKNOWLEDGE);
            MessageConsumer consumer = session.createDurableConsumer(session.createTopic("t"), "durable");
            Session sending = sender.createSession();
            sending.createProducer(sending.createTopic("t")).send(sending.createTextMessage("m"));
            Message received = consumer.receive(5_000);
            assertNotNull(received);
            consumer.close();
            assertThrows(JMSException.class, () -> session.unsubscribe("durable"));

            received.acknowledge();

            assertDoesNotThrow(() -> session.unsubscribe("durable"));
        }
    }

    /** §8.3.5: closing the session that held the message gives it back, and nothing is held any more. */
    @Test
    void unsubscribeSucceedsOnceTheHoldingSessionIsClosed() throws JMSException {
        try (Connection connection = network.createConnection(); Connection sender = network.createConnection()) {
            connection.setClientID("client");
            connection.start();
            Session holding = connection.createSession(Session.CLIENT_ACKNOWLEDGE);
            MessageConsumer consumer = holding.createDurableConsumer(holding.createTopic("t"), "durable");
            Session sending = sender.createSession();
            sending.createProducer(sending.createTopic("t")).send(sending.createTextMessage("m"));
            assertNotNull(consumer.receive(5_000));
            consumer.close();
            Session other = connection.createSession();
            assertThrows(JMSException.class, () -> other.unsubscribe("durable"));

            holding.close();

            assertDoesNotThrow(() -> other.unsubscribe("durable"));
        }
    }

    /** A shared non-durable subscription has names of its own: what it holds is not the durable one's. */
    @Test
    void unsubscribeIgnoresAMessageHeldByANonDurableSubscriptionOfTheSameName() throws JMSException {
        try (Connection connection = network.createConnection(); Connection sender = network.createConnection()) {
            connection.setClientID("client");
            connection.start();
            Session session = connection.createSession(Session.CLIENT_ACKNOWLEDGE);
            session.createDurableConsumer(session.createTopic("kept"), "name").close();
            MessageConsumer shared = session.createSharedConsumer(session.createTopic("t"), "name");
            Session sending = sender.createSession();
            sending.createProducer(sending.createTopic("t")).send(sending.createTextMessage("m"));
            assertNotNull(shared.receive(5_000));
            shared.close();

            assertDoesNotThrow(() -> session.unsubscribe("name"));
        }
    }

    /** §8.3.5: the consumer that held the message was replaced; the message is still not acknowledged. */
    @Test
    void unsubscribeIsRefusedAfterTheHoldingConsumerWasReplaced() throws JMSException {
        try (Connection connection = network.createConnection(); Connection sender = network.createConnection()) {
            connection.setClientID("client");
            connection.start();
            Session session = connection.createSession(Session.CLIENT_ACKNOWLEDGE);
            Topic topic = session.createTopic("t");
            MessageConsumer consumer = session.createDurableConsumer(topic, "durable");
            Session sending = sender.createSession();
            sending.createProducer(sending.createTopic("t")).send(sending.createTextMessage("m"));
            assertNotNull(consumer.receive(5_000));
            consumer.close();
            session.createDurableConsumer(topic, "durable").close();

            assertThrows(JMSException.class, () -> session.unsubscribe("durable"));
        }
    }

    /** §6.2.10: acknowledging a message still counts once the consumer that received it was replaced. */
    @Test
    void aMessageOfAReplacedConsumerIsStillAcknowledged() throws JMSException {
        withAReplacedConsumer(Session.CLIENT_ACKNOWLEDGE, (session, topic, replacement, received) -> {
            received.acknowledge();
            replacement.close();
            session.close();
        }, Assertions::assertNull);
    }

    /** The same for a commit. */
    @Test
    void aMessageOfAReplacedConsumerIsCommitted() throws JMSException {
        withAReplacedConsumer(Session.SESSION_TRANSACTED, (session, topic, replacement, received) -> {
            session.commit();
            replacement.close();
            session.close();
        }, Assertions::assertNull);
    }

    /** §6.2.11: what is given back goes to the consumer that took the place of the closed one. */
    @Test
    void aRecoveredMessageReachesTheConsumerThatReplacedItsOwn() throws JMSException {
        withAReplacedConsumer(Session.CLIENT_ACKNOWLEDGE, (session, topic, replacement, received) -> {
            assertNull(replacement.receiveNoWait(), "the message is still held");
            session.recover();
            Message again = replacement.receive(5_000);
            assertNotNull(again);
            assertTrue(again.getJMSRedelivered());
        }, Assertions::assertNotNull);
    }

    /** Closing a closed consumer again leaves the one that replaced it alone. */
    @Test
    void closingAReplacedConsumerAgainLeavesItsReplacementOpen() throws JMSException {
        try (Connection connection = network.createConnection(); Connection sender = network.createConnection()) {
            connection.setClientID("client");
            connection.start();
            Session session = connection.createSession(Session.CLIENT_ACKNOWLEDGE);
            Topic topic = session.createTopic("t");
            MessageConsumer consumer = session.createDurableConsumer(topic, "durable");
            Session sending = sender.createSession();
            MessageProducer producer = sending.createProducer(sending.createTopic("t"));
            producer.send(sending.createTextMessage("held"));
            assertNotNull(consumer.receive(5_000));
            consumer.close();
            MessageConsumer replacement = session.createDurableConsumer(topic, "durable");

            consumer.close();
            producer.send(sending.createTextMessage("next"));

            Message next = replacement.receive(5_000);
            assertNotNull(next);
            assertEquals("next", next.getBody(String.class));
        }
    }

    /** §8.3.3: a subscription is not changed while a message of it is held, as in the JVM. */
    @Test
    void aDurableSubscriptionHoldingAMessageIsNotChanged() throws JMSException {
        withAReplacedConsumer(Session.CLIENT_ACKNOWLEDGE, (session, topic, replacement, received) -> {
            replacement.close();
            Topic other = session.createTopic("other");
            assertThrows(JMSException.class, () -> session.createDurableConsumer(other, "durable"));
            assertThrows(JMSException.class, () -> session.createDurableConsumer(topic, "durable", "a = 1", false));
            assertThrows(JMSException.class, () -> session.createSharedDurableConsumer(topic, "durable"));
            assertThrows(JMSException.class, () -> session.unsubscribe("durable"));
            received.acknowledge();
            assertDoesNotThrow(() -> session.unsubscribe("durable"));
        }, null);
    }

    /** A shared non-durable subscription of the same name is another one: nothing is given back for it. */
    @Test
    void aNonDurableSubscriptionOfTheSameNameLeavesTheHeldMessageAlone() throws JMSException {
        withAReplacedConsumer(Session.CLIENT_ACKNOWLEDGE, (session, topic, replacement, received) -> {
            replacement.close();
            session.createSharedConsumer(topic, "durable").close();
            assertThrows(JMSException.class, () -> session.unsubscribe("durable"));
        }, null);
    }

    /** §8.3.4: another consumer of a shared durable subscription does not give back what a closed one held. */
    @Test
    void anotherSharedConsumerLeavesTheHeldMessageAlone() throws JMSException {
        try (Connection connection = network.createConnection(); Connection sender = network.createConnection()) {
            connection.setClientID("client");
            connection.start();
            Session session = connection.createSession(Session.CLIENT_ACKNOWLEDGE);
            Topic topic = session.createTopic("t");
            MessageConsumer consumer = session.createSharedDurableConsumer(topic, "durable");
            Session sending = sender.createSession();
            sending.createProducer(sending.createTopic("t")).send(sending.createTextMessage("m"));
            Message received = consumer.receive(5_000);
            assertNotNull(received);
            consumer.close();
            session.createSharedDurableConsumer(topic, "durable").close();
            assertThrows(JMSException.class, () -> session.unsubscribe("durable"));

            received.acknowledge();

            assertDoesNotThrow(() -> session.unsubscribe("durable"));
        }
    }

    private interface Replaced {
        void run(Session session, Topic topic, MessageConsumer replacement, Message received) throws JMSException;
    }

    private interface Left {
        void check(Message message);
    }

    /**
     * A durable consumer receives a message, is closed and is replaced. Then, if {@code left} is
     * given, what another connection of the same client finds in the subscription is checked.
     */
    private void withAReplacedConsumer(int mode, Replaced scenario, Left left) throws JMSException {
        try (Connection sender = network.createConnection()) {
            try (Connection connection = network.createConnection()) {
                connection.setClientID("client");
                connection.start();
                Session session = connection.createSession(mode);
                Topic topic = session.createTopic("t");
                MessageConsumer consumer = session.createDurableConsumer(topic, "durable");
                Session sending = sender.createSession();
                sending.createProducer(sending.createTopic("t")).send(sending.createTextMessage("m"));
                Message received = consumer.receive(5_000);
                assertNotNull(received);
                consumer.close();

                scenario.run(session, topic, session.createDurableConsumer(topic, "durable"), received);
            }
            if (left != null) {
                try (Connection again = network.createConnection()) {
                    again.setClientID("client");
                    again.start();
                    Session session = again.createSession();
                    left.check(session.createDurableConsumer(session.createTopic("t"), "durable").receive(1_000));
                }
            }
        }
    }

    private void assertUnsubscribeRefused(int mode) throws JMSException {
        try (Connection connection = network.createConnection(); Connection sender = network.createConnection()) {
            connection.setClientID("client");
            connection.start();
            Session session = connection.createSession(mode);
            Topic topic = session.createTopic("t");
            MessageConsumer consumer = session.createDurableConsumer(topic, "durable");
            Session sending = sender.createSession();
            sending.createProducer(sending.createTopic("t")).send(sending.createTextMessage("m"));
            assertNotNull(consumer.receive(5_000));
            consumer.close();

            assertThrows(JMSException.class, () -> session.unsubscribe("durable"));
        }
    }

    /** §3.4.13: without a delay, the delivery time is the time of the send, as in the JVM. */
    @Test
    void deliveryTimeReachesTheConsumerWithoutADelay() throws JMSException {
        try (Connection connection = network.createConnection()) {
            Message received = roundTrip(connection, connection.createSession().createMessage());

            assertEquals(received.getJMSTimestamp(), received.getJMSDeliveryTime());
        }
    }

    /** §3.4.5: a correlation identifier set as bytes is returned as those bytes, as in the JVM. */
    @Test
    void correlationIdBytesAreKept() throws JMSException {
        byte[] identifier = {(byte) 0xff, 0, (byte) 0x80};
        try (Connection connection = network.createConnection()) {
            Message message = connection.createSession().createMessage();
            message.setJMSCorrelationIDAsBytes(identifier);

            assertArrayEquals(identifier, roundTrip(connection, message).getJMSCorrelationIDAsBytes());
        }
    }

    private static Message roundTrip(Connection connection, Message message) throws JMSException {
        connection.start();
        Session session = connection.createSession();
        Queue queue = session.createQueue("round-trip");
        session.createProducer(queue).send(message);
        Message received = session.createConsumer(queue).receive(5_000);
        assertNotNull(received);
        return received;
    }

    /** §6.2.2: a temporary destination is consumed by the connection that created it only. */
    @Test
    void aTemporaryReplyToStaysTemporary() throws JMSException {
        try (Connection requester = network.createConnection(); Connection replier = network.createConnection()) {
            requester.start();
            replier.start();
            Session asking = requester.createSession();
            TemporaryQueue replies = asking.createTemporaryQueue();
            Message request = asking.createMessage();
            request.setJMSReplyTo(replies);
            asking.createProducer(asking.createQueue("requests")).send(request);
            Session answering = replier.createSession();
            Message received = answering.createConsumer(answering.createQueue("requests")).receive(5_000);

            assertInstanceOf(TemporaryQueue.class, received.getJMSReplyTo());
            Queue replyTo = (Queue) received.getJMSReplyTo();
            assertThrows(JMSException.class, () -> answering.createConsumer(replyTo));
        }
    }

    /** §3.4.7, §3.5.11: a message never delivered from this queue is not a redelivery. */
    @Test
    void browsingAResentMessageDoesNotShowThePreviousDeliveries() throws JMSException {
        try (Connection connection = network.createConnection()) {
            connection.start();
            Session session = connection.createSession(Session.CLIENT_ACKNOWLEDGE);
            Queue first = session.createQueue("first");
            Queue second = session.createQueue("second");
            session.createProducer(first).send(session.createTextMessage("m"));
            MessageConsumer consumer = session.createConsumer(first);
            assertNotNull(consumer.receive(5_000));
            session.recover();
            Message redelivered = consumer.receive(5_000);
            assertNotNull(redelivered);
            redelivered.acknowledge();

            session.createProducer(second).send(redelivered);

            assertNeverDelivered((Message) session.createBrowser(second).getEnumeration().nextElement());
        }
    }

    /** A peer that is not a Tassis client may say a delivery count in what it sends: the queue starts afresh. */
    @Test
    void theDeliveryCountAPeerSendsIsNotKept() throws Exception {
        try (Wire wire = new Wire(server.port()).ready()) {
            wire.attachSender(0, "counted");
            wire.transfer(0, 0, new AmqpMessage(new Header(null, null, null, null, 3L), null, null, null, null,
                    List.of(new AmqpValue("m")), null));
            assertEquals(new Accepted(), wire.expect(Disposition.class).state());
        }
        try (Connection connection = network.createConnection()) {
            connection.start();
            Session session = connection.createSession();
            Queue queue = session.createQueue("counted");

            assertNeverDelivered((Message) session.createBrowser(queue).getEnumeration().nextElement());
            Message received = session.createConsumer(queue).receive(5_000);
            assertNotNull(received);
            assertFalse(received.getJMSRedelivered(), "JMSRedelivered");
            assertEquals(1, received.getIntProperty("JMSXDeliveryCount"));
        }
    }

    private static void assertNeverDelivered(Message browsed) throws JMSException {
        assertFalse(browsed.getJMSRedelivered(), "JMSRedelivered");
        assertFalse(browsed.propertyExists("JMSXDeliveryCount"), "JMSXDeliveryCount");
    }

    /** §6.2.2: the connection that created a temporary queue may consume it by a reply-to naming it. */
    @Test
    void theOwnerConsumesItsTemporaryQueueByAReplyToThatCameBack() throws JMSException {
        try (Connection connection = network.createConnection()) {
            Session session = connection.createSession();
            TemporaryQueue replies = session.createTemporaryQueue();
            Message message = session.createMessage();
            message.setJMSReplyTo(replies);
            Queue replyTo = (Queue) roundTrip(connection, message).getJMSReplyTo();
            session.createProducer(replyTo).send(session.createTextMessage("answer"));

            assertNotNull(session.createConsumer(replyTo).receive(5_000));
        }
    }

    /** §6.2.2: another connection sends to a reply-to queue, and cannot once it is deleted. */
    @Test
    void aTemporaryReplyToIsSentToUntilItIsDeleted() throws JMSException {
        try (Connection requester = network.createConnection(); Connection replier = network.createConnection()) {
            requester.start();
            Session asking = requester.createSession();
            TemporaryQueue replies = asking.createTemporaryQueue();
            Message request = asking.createMessage();
            request.setJMSReplyTo(replies);
            Queue replyTo = (Queue) roundTrip(replier, request).getJMSReplyTo();
            Session answering = replier.createSession();
            answering.createProducer(replyTo).send(answering.createTextMessage("answer"));
            MessageConsumer consumer = asking.createConsumer(replies);
            assertNotNull(consumer.receive(5_000));

            consumer.close();
            replies.delete();

            MessageProducer producer = answering.createProducer(null);
            Message late = answering.createMessage();
            assertThrows(JMSException.class, () -> producer.send(replyTo, late));
        }
    }

    /** §6.2.2: the same for a temporary topic. */
    @Test
    void aTemporaryTopicReplyToStaysTemporary() throws JMSException {
        try (Connection requester = network.createConnection(); Connection replier = network.createConnection()) {
            TemporaryTopic replies = requester.createSession().createTemporaryTopic();
            Message request = requester.createSession().createMessage();
            request.setJMSReplyTo(replies);
            Message received = roundTrip(replier, request);

            Topic replyTo = assertInstanceOf(TemporaryTopic.class, received.getJMSReplyTo());
            assertEquals(replies.getTopicName(), replyTo.getTopicName());
            Session consuming = replier.createSession();
            assertThrows(JMSException.class, () -> consuming.createConsumer(replyTo));
        }
    }

    /** §3.4.5: octets that are the UTF-8 of a text read as that text, as in the JVM. */
    @Test
    void correlationIdBytesOfATextReadAsTheText() throws JMSException {
        byte[] identifier = "order 42".getBytes(StandardCharsets.UTF_8);
        try (Connection connection = network.createConnection()) {
            Message message = connection.createSession().createMessage();
            message.setJMSCorrelationIDAsBytes(identifier);
            Message received = roundTrip(connection, message);

            assertEquals("order 42", received.getJMSCorrelationID());
            assertArrayEquals(identifier, received.getJMSCorrelationIDAsBytes());
        }
    }

    /**
     * AMQP 1.0 part 5, §5.3.1: a SASL frame holds 512 octets at most, so credentials that RFC 4616
     * §2 allows may not fit. They are refused as credentials, in both APIs.
     */
    @Test
    void credentialsTooLongForASaslFrameAreRefused() {
        String name = "n".repeat(255);
        String password = "p".repeat(255);
        TassisBroker.named(broker).addUser(name, password);

        JMSSecurityException refused = assertThrows(JMSSecurityException.class,
                () -> network.createConnection(name, password));
        assertTrue(refused.getMessage().contains("512"), refused.getMessage());
        assertFalse(refused.getMessage().contains(password), refused.getMessage());
        assertThrows(JMSSecurityRuntimeException.class, () -> network.createContext(name, password));
    }

    /** However long they are, past the largest AMQP frame the client accepts included. */
    @Test
    void hugeCredentialsAreRefusedAsTheOthers() {
        String password = "p".repeat(300_000);
        TassisBroker.named(broker).addUser("bob", password);

        assertThrows(JMSSecurityException.class, () -> network.createConnection("bob", password));
    }

    /** The documented limit: 476 octets for both, less the length of the host name, here 127.0.0.1. */
    @Test
    void theLongestCredentialsThatFitASaslFrameConnect() {
        String name = "n".repeat(200);
        String password = "p".repeat(476 - "127.0.0.1".length() - name.length());
        TassisBroker.named(broker).addUser(name, password);

        assertDoesNotThrow(() -> network.createContext(name, password).close());
        assertThrows(JMSSecurityRuntimeException.class,
                () -> network.createContext(name, password + "p"));
    }

    /** The limit counts the octets of the UTF-8, not the characters. */
    @Test
    void theSaslLimitCountsOctets() {
        String password = "\u00e9".repeat(300);
        TassisBroker.named(broker).addUser("bob", password);

        JMSSecurityException refused = assertThrows(JMSSecurityException.class,
                () -> network.createConnection("bob", password));
        assertTrue(refused.getMessage().contains("512"), refused.getMessage());
    }

    /** RFC 4616 §2: U+0000 separates the fields of SASL PLAIN, so neither of them can hold it. */
    @Test
    void credentialsHoldingANulAreRefused() {
        TassisBroker.named(broker).addUser("bob", "one\u0000two");

        assertThrows(JMSSecurityException.class, () -> network.createConnection("bob", "one\u0000two"));
    }

    /**
     * Accepted limit (BUG.md T-049): over the network setClientID opens another connection, which
     * a password changed in the meantime no longer allows. The connection to the broker is then closed.
     */
    @Test
    void setClientIdAfterAPasswordChangeIsRefusedAndClosesTheConnection() throws JMSException {
        TassisBroker.named(broker).addUser("bob", "one");
        try (Connection connection = network.createConnection("bob", "one")) {
            TassisBroker.named(broker).addUser("bob", "two");

            assertThrows(JMSSecurityException.class, () -> connection.setClientID("late"));
            // A session is made without asking the broker: what needs it fails.
            Session session = connection.createSession();
            JMSException closed = assertThrows(JMSException.class, session::createTemporaryQueue);
            assertTrue(closed.getMessage().contains("closed"), closed.getMessage());
        }
        // The identifier is held by nobody.
        try (Connection next = network.createConnection("bob", "two")) {
            assertDoesNotThrow(() -> next.setClientID("late"));
        }
    }
}
