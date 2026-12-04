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
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.vidocq.tassis.amqp.internal.messaging.Accepted;
import io.vidocq.tassis.amqp.internal.messaging.AmqpMessage;
import io.vidocq.tassis.amqp.internal.messaging.AmqpValue;
import io.vidocq.tassis.amqp.internal.messaging.Header;
import io.vidocq.tassis.amqp.internal.transport.Disposition;
import io.vidocq.tassis.core.TassisBroker;
import io.vidocq.tassis.core.TassisConnectionFactory;
import jakarta.jms.Connection;
import jakarta.jms.JMSException;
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
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** What the network changes in the behaviour of the in-VM broker (BUG.md T-040 to T-044, T-048, T-049). */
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
    @Disabled("T-053: open, see BUG.md")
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

    /** §6.1.1, RFC 4616 §2: a declared user with 255 octets of name and password connects. */
    @Test
    @Disabled("T-048 (#30): open, see BUG.md")
    void longCredentialsConnect() {
        String name = "n".repeat(255);
        String password = "p".repeat(255);
        TassisBroker.named(broker).addUser(name, password);

        assertDoesNotThrow(() -> network.createContext(name, password).close());
    }

    /** TassisBroker.removeUser, usage "Authentication": open connections stay open after a change. */
    @Test
    @Disabled("T-049 (#30): open, see BUG.md")
    void setClientIdAfterAPasswordChangeLeavesTheOpenConnectionUsable() throws JMSException {
        TassisBroker.named(broker).addUser("bob", "one");
        try (Connection connection = network.createConnection("bob", "one")) {
            TassisBroker.named(broker).addUser("bob", "two");

            assertDoesNotThrow(() -> connection.setClientID("late"));
            assertDoesNotThrow(() -> connection.createSession().createTemporaryQueue());
        }
    }
}
