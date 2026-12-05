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
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.vidocq.tassis.core.TassisConnectionFactory;
import jakarta.jms.BytesMessage;
import jakarta.jms.Connection;
import jakarta.jms.ConnectionFactory;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.Session;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.apache.activemq.artemis.api.core.SimpleString;
import org.apache.activemq.artemis.core.config.impl.ConfigurationImpl;
import org.apache.activemq.artemis.core.security.CheckType;
import org.apache.activemq.artemis.core.security.Role;
import org.apache.activemq.artemis.core.settings.impl.AddressFullMessagePolicy;
import org.apache.activemq.artemis.core.settings.impl.AddressSettings;
import org.apache.activemq.artemis.spi.core.security.ActiveMQSecurityManager;
import org.apache.qpid.jms.JmsConnectionFactory;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Artemis with small limits, and Artemis ending a link: bodies at the frame and message
 * boundaries, an address that is full, a destination that is deleted, a send that is not
 * allowed. Apache Qpid JMS runs what is a matter of behaviour, as witness.
 */
@Timeout(60)
class ArtemisLimitsTest {

    private static final int PORT = Ports.free();
    private static final int SMALL_FRAMES = Ports.free();
    private static final int SMALLEST_FRAMES = Ports.free();
    private static final long SOON = 10_000;

    enum Client {
        TASSIS, QPID
    }

    /** The acceptor connected to, by the size of the frames it takes. */
    enum Frames {
        PLAIN, SMALL, SMALLEST
    }

    private static ArtemisBroker broker;

    @BeforeAll
    static void startBroker() throws Exception {
        ConfigurationImpl configuration = ArtemisBroker.inMemory(ArtemisBroker.acceptor(PORT, ""),
                ArtemisBroker.acceptor(SMALL_FRAMES, ";maxFrameSize=4096"),
                ArtemisBroker.acceptor(SMALLEST_FRAMES, ";maxFrameSize=512"));
        configuration.setSecurityEnabled(true);
        // The roles of an address are what the security manager below is asked about.
        configuration.putSecurityRoles("#", Set.of(new Role("all", true, true, true, true, true, true, true, true,
                true, true)));
        configuration.putSecurityRoles("forbidden.#", Set.of(new Role("readers", false, true, true, true, true, true,
                true, true, true, true)));
        configuration.addAddressSetting("full.fail.#", new AddressSettings().setMaxSizeBytes(20_000)
                .setPageSizeBytes(10_000).setAddressFullMessagePolicy(AddressFullMessagePolicy.FAIL));
        configuration.addAddressSetting("full.block.#", new AddressSettings().setMaxSizeBytes(20_000)
                .setPageSizeBytes(10_000).setAddressFullMessagePolicy(AddressFullMessagePolicy.BLOCK));
        broker = new ArtemisBroker(PORT, configuration);
        broker.embedded.setSecurityManager(new RolesOfTheAddress());
        broker.start();
    }

    @AfterAll
    static void stopBroker() throws Exception {
        broker.close();
    }

    private static ConnectionFactory factory(Client client, int port) {
        return client == Client.TASSIS ? TassisConnectionFactory.fromUrl("tassis:amqp://127.0.0.1:" + port)
                : new JmsConnectionFactory("amqp://127.0.0.1:" + port);
    }

    private static void report(String scenario, Client client, String observed) {
        System.out.println("OBSERVED " + scenario + " [" + client + "] " + observed);
    }

    // ---- sizes ------------------------------------------------------------------------

    /** Part 2, §2.7.1 and §2.6.14: a message larger than a frame takes several transfers. */
    @ParameterizedTest
    @CsvSource({"PLAIN, 262144", "PLAIN, 16777216", "SMALL, 4096", "SMALL, 262144", "SMALLEST, 512", "SMALLEST, 4096"})
    void bodiesAroundABoundaryComeBackAsSent(Frames frames, int boundary) throws Exception {
        int port = switch (frames) {
            case PLAIN -> PORT;
            case SMALL -> SMALL_FRAMES;
            case SMALLEST -> SMALLEST_FRAMES;
        };
        try (Connection connection = factory(Client.TASSIS, port).createConnection()) {
            Session session = connection.createSession();
            jakarta.jms.Queue queue = session.createQueue("size-" + UUID.randomUUID());
            MessageProducer producer = session.createProducer(queue);
            MessageConsumer consumer = session.createConsumer(queue);
            connection.start();
            // The boundary is that of a frame or of the encoded message, which is the body and
            // its envelope: every body size from well below the boundary up to it covers the
            // octet before and the octet after. Around 16 MiB, three sizes only.
            int from = boundary > 1_000_000 ? boundary - 1 : boundary - 400;
            int to = boundary + 1;
            for (int size = Math.max(0, from); size <= to; size++) {
                byte[] body = new byte[size];
                new Random(size).nextBytes(body);
                BytesMessage message = session.createBytesMessage();
                message.writeBytes(body);
                producer.send(message);
                Message received = consumer.receive(SOON);
                assertNotNull(received, "size " + size);
                assertArrayEquals(body, received.getBody(byte[].class), "size " + size);
            }
        }
    }

    // ---- a full address ---------------------------------------------------------------

    @ParameterizedTest
    @EnumSource(Client.class)
    void aSendToAFullAddressFailsAndTheConnectionStillSends(Client client) throws Exception {
        String full = "full.fail." + UUID.randomUUID();
        try (Connection connection = factory(client, PORT).createConnection()) {
            Session session = connection.createSession();
            jakarta.jms.Queue queue = session.createQueue(full);
            session.createConsumer(queue).close();
            MessageProducer producer = session.createProducer(queue);
            int accepted = 0;
            JMSException refused = null;
            while (refused == null && accepted < 1_000) {
                try {
                    producer.send(session.createTextMessage("x".repeat(1_000)));
                    accepted++;
                } catch (JMSException e) {
                    refused = e;
                }
            }
            report("full address", client, accepted + " accepted, then " + refused);
            assertNotNull(refused, "nothing refused");
            assertEquals(accepted, broker.count(full), "every send that returned is there");
            session.createProducer(session.createQueue("other-" + UUID.randomUUID()))
                    .send(session.createTextMessage("still able"));
        }
    }

    @ParameterizedTest
    @EnumSource(Client.class)
    void aSendHeldUpByAFullAddressEndsWhenTheConnectionIsClosed(Client client) throws Exception {
        String full = "full.block." + UUID.randomUUID();
        Connection connection = factory(client, PORT).createConnection();
        Session session = connection.createSession();
        jakarta.jms.Queue queue = session.createQueue(full);
        session.createConsumer(queue).close();
        MessageProducer producer = session.createProducer(queue);
        Attempt sending = Attempt.to(() -> {
            while (true) {
                producer.send(session.createTextMessage("x".repeat(1_000)));
            }
        });
        assertTrue(!sending.endsWithin(2_000), "not held up: " + sending.outcome());

        Attempt close = Attempt.to(connection::close);

        boolean closed = close.endsWithin(SOON);
        boolean ended = sending.endsWithin(SOON);
        report("send blocked by a full address, then close()", client,
                "close " + close.outcome() + "; send " + sending.outcome());
        assertTrue(closed, close.outcome());
        assertTrue(ended, sending.outcome());
    }

    // ---- a link ended by the broker ---------------------------------------------------

    @ParameterizedTest
    @EnumSource(Client.class)
    void aReceiveOnAQueueTheBrokerDeletesSaysSo(Client client) throws Exception {
        String name = "deleted-" + UUID.randomUUID();
        try (Connection connection = factory(client, PORT).createConnection()) {
            CompletableFuture<JMSException> told = new CompletableFuture<>();
            connection.setExceptionListener(told::complete);
            Session session = connection.createSession();
            MessageConsumer consumer = session.createConsumer(session.createQueue(name));
            connection.start();
            Attempt waiting = Attempt.of(consumer::receive);
            assertTrue(!waiting.endsWithin(300));

            broker.embedded.getActiveMQServer().destroyQueue(SimpleString.of(name), null, false, true);

            assertTrue(waiting.endsWithin(SOON), waiting.outcome());
            Attempt next = Attempt.of(() -> consumer.receive(2_000));
            next.endsWithin(SOON);
            report("queue deleted under a consumer", client, "receive() " + waiting.outcome() + "; next receive(2000) "
                    + next.outcome() + "; exception listener told: " + told.isDone());
            // Null is what a closed consumer returns, and nobody closed this one.
            assertInstanceOf(JMSException.class, waiting.failure(), waiting.outcome());
            assertTrue(waiting.failure().getMessage().contains("amqp:resource-deleted"), waiting.outcome());
            assertInstanceOf(jakarta.jms.IllegalStateException.class, next.failure(), next.outcome());
        }
    }

    @ParameterizedTest
    @EnumSource(Client.class)
    void aListenerOnAQueueTheBrokerDeletesIsNotLeftInSilence(Client client) throws Exception {
        String name = "deleted-listener-" + UUID.randomUUID();
        try (Connection connection = factory(client, PORT).createConnection()) {
            CompletableFuture<JMSException> told = new CompletableFuture<>();
            connection.setExceptionListener(told::complete);
            Session session = connection.createSession();
            MessageConsumer consumer = session.createConsumer(session.createQueue(name));
            LinkedBlockingQueue<Message> heard = new LinkedBlockingQueue<>();
            consumer.setMessageListener(heard::add);
            connection.start();
            Thread.sleep(300);

            broker.embedded.getActiveMQServer().destroyQueue(SimpleString.of(name), null, false, true);
            Thread.sleep(1_000);
            // The queue comes back with the next send: does the listener hear of it, or anything?
            Session other = connection.createSession();
            other.createProducer(other.createQueue(name)).send(other.createTextMessage("after"));
            Message got = heard.poll(3, TimeUnit.SECONDS);

            report("queue deleted under a listener", client,
                    "message heard after: " + (got != null) + "; exception listener told: " + told.isDone());
            assertTrue(got != null || told.isDone(), "the listener is dead and nobody was told");
        }
    }

    // ---- a send that is not allowed -------------------------------------------------

    @ParameterizedTest
    @EnumSource(Client.class)
    void aSendThatIsNotAllowedFailsAndTheConnectionStillSends(Client client) throws Exception {
        try (Connection connection = factory(client, PORT).createConnection()) {
            Session session = connection.createSession();
            MessageProducer producer = session.createProducer(null);
            Attempt refused = Attempt.to(() -> producer
                    .send(session.createQueue("forbidden." + UUID.randomUUID()), session.createTextMessage("no")));
            assertTrue(refused.endsWithin(SOON), refused.outcome());
            Attempt allowed = Attempt.to(() -> producer
                    .send(session.createQueue("allowed-" + UUID.randomUUID()), session.createTextMessage("yes")));
            assertTrue(allowed.endsWithin(SOON), allowed.outcome());
            report("send not allowed", client, "refused: " + refused.outcome() + "; next: " + allowed.outcome());
            assertNotNull(refused.failure());
            assertEquals(null, allowed.failure(), allowed.outcome());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aCommitWithASendThatIsNotAllowedChangesNothing(boolean forbiddenFirst) throws Exception {
        String allowed = "allowed-" + UUID.randomUUID();
        try (Connection connection = factory(Client.TASSIS, PORT).createConnection()) {
            Session session = connection.createSession(Session.SESSION_TRANSACTED);
            MessageProducer producer = session.createProducer(null);
            String forbidden = "forbidden." + UUID.randomUUID();
            for (String name : forbiddenFirst ? List.of(forbidden, allowed) : List.of(allowed, forbidden)) {
                producer.send(session.createQueue(name), session.createTextMessage(name));
            }
            Attempt commit = Attempt.to(session::commit);
            assertTrue(commit.endsWithin(SOON), commit.outcome());
            report("commit with a send not allowed", Client.TASSIS, commit.outcome());
            assertNotNull(commit.failure());
            assertEquals(0, broker.count(allowed));
            producer.send(session.createQueue(allowed), session.createTextMessage("next"));
            Attempt again = Attempt.to(session::commit);
            assertTrue(again.endsWithin(SOON), again.outcome());
            assertEquals(null, again.failure(), again.outcome());
        }
    }

    /** Anybody may do what some role of the address allows. */
    private static final class RolesOfTheAddress implements ActiveMQSecurityManager {

        @Override
        public boolean validateUser(String user, String password) {
            return true;
        }

        @Override
        public boolean validateUserAndRole(String user, String password, Set<Role> roles, CheckType checkType) {
            return roles.stream().anyMatch(checkType::hasRole);
        }
    }
}
