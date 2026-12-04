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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.vidocq.tassis.core.TassisConnectionFactory;
import io.vidocq.tassis.interop.FaultProxy.Way;
import jakarta.jms.ConnectionFactory;
import jakarta.jms.JMSConsumer;
import jakarta.jms.JMSContext;
import jakarta.jms.Message;
import jakarta.jms.Queue;
import jakarta.jms.TransactionRolledBackException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;
import org.apache.qpid.jms.JmsConnectionFactory;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * The connection to Artemis cut at a chosen instant of a send, a commit or an acknowledge: what
 * the client is told, and what the queue then holds. Apache Qpid JMS runs the same, as witness.
 */
@Timeout(40)
class ArtemisCutTest {

    private static final int PORT = 25_680;
    private static final int TLS_PORT = 25_681;
    private static final long SOON = 5_000;
    /** The descriptor of {@code discharge} (part 4, §4.5.2), as both clients write it. */
    private static final byte[] DISCHARGE = {0x00, 0x53, 0x32};

    enum Client {
        TASSIS, TASSIS_TLS, QPID
    }

    private static ArtemisBroker broker;
    private static Path keyStore;
    private static TestCertificates certificate;

    private FaultProxy proxy;
    private String unique;

    @BeforeAll
    static void startBroker() throws Exception {
        keyStore = Files.createTempFile("tassis-faults", ".p12");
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

    @BeforeEach
    void names() {
        unique = UUID.randomUUID().toString();
    }

    @AfterEach
    void closeProxy() {
        if (proxy != null) {
            proxy.close();
        }
    }

    private ConnectionFactory through(Client client) {
        proxy = new FaultProxy(client == Client.TASSIS_TLS ? TLS_PORT : PORT);
        return switch (client) {
            case TASSIS -> TassisConnectionFactory.fromUrl("tassis:amqp://127.0.0.1:" + proxy.port());
            case TASSIS_TLS -> TassisConnectionFactory.fromUrl("tassis:amqps://localhost:" + proxy.port())
                    .withSslContext(certificate.client());
            case QPID -> new JmsConnectionFactory("amqp://127.0.0.1:" + proxy.port());
        };
    }

    private void report(String scenario, Client client, String observed) {
        System.out.println("OBSERVED " + scenario + " [" + client + "] " + observed);
    }

    // ---- synchronous send (§7.2) --------------------------------------------------------

    @ParameterizedTest
    @EnumSource(Client.class)
    void aSendWhoseRequestIsLostFailsAndSendsNothing(Client client) throws Exception {
        String queue = "send-request-" + unique;
        try (JMSContext context = through(client).createContext()) {
            context.createProducer().send(context.createQueue(queue), "before");
            proxy.freeze(Way.TO_BROKER);
            Attempt send = Attempt.to(() -> context.createProducer().send(context.createQueue(queue), "lost"));
            assertTrue(proxy.awaitHeld(Way.TO_BROKER, SOON));
            proxy.cut();

            assertTrue(send.endsWithin(SOON), send.outcome());
            report("send, request lost", client, send.outcome());
            assertNotNull(send.failure(), "§7.2: a send that returns has sent");
            assertEquals(java.util.List.of("before"), broker.bodies(queue));
        }
    }

    @ParameterizedTest
    @EnumSource(Client.class)
    void aSendWhoseAnswerIsLostFailsThoughTheMessageIsThere(Client client) throws Exception {
        String queue = "send-answer-" + unique;
        try (JMSContext context = through(client).createContext()) {
            context.createProducer().send(context.createQueue(queue), "before");
            proxy.freeze(Way.TO_CLIENT);
            Attempt send = Attempt.to(() -> context.createProducer().send(context.createQueue(queue), "arrived"));
            assertTrue(broker.awaitCount(queue, 2, SOON));
            assertFalse(send.endsWithin(300), "§7.2: nothing says the broker has it: " + send.outcome());
            proxy.reset();

            assertTrue(send.endsWithin(SOON), send.outcome());
            report("send, answer lost", client, send.outcome());
            assertNotNull(send.failure());
            assertEquals(java.util.List.of("before", "arrived"), broker.bodies(queue));
        }
    }

    // ---- commit (§6.2.7) ----------------------------------------------------------------

    /** A commit of one send, which the Tassis client makes without a transaction. */
    @Disabled("BUG.md T-054")
    @ParameterizedTest
    @EnumSource(Client.class)
    void aCommitOfOneSendThatTookEffectIsNotReportedAsRolledBack(Client client) throws Exception {
        String queue = "commit-one-" + unique;
        try (JMSContext context = through(client).createContext(JMSContext.SESSION_TRANSACTED)) {
            context.createProducer().send(context.createQueue(queue), "warm-up");
            context.commit();
            context.createProducer().send(context.createQueue(queue), "committed");
            proxy.freeze(Way.TO_CLIENT);
            Attempt commit = Attempt.to(context::commit);
            assertTrue(broker.awaitCount(queue, 2, SOON), "queue holds " + broker.count(queue));
            proxy.cut();

            assertTrue(commit.endsWithin(SOON), commit.outcome());
            report("commit of one send, answer lost", client, commit.outcome());
            assertNotNull(commit.failure());
            assertEquals(2, broker.drain(queue).size(), "the broker committed");
            assertFalse(isRolledBack(commit.failure()),
                    "§6.2.7: a commit that took effect is not a rollback: " + commit.outcome());
        }
    }

    @Disabled("BUG.md T-054")
    @ParameterizedTest
    @EnumSource(value = Client.class, names = {"TASSIS", "QPID"})
    void aCommitWhoseDischargeAnswerIsLostIsNotReportedAsRolledBack(Client client) throws Exception {
        String in = "discharge-answer-in-" + unique;
        String out = "discharge-answer-out-" + unique;
        ConnectionFactory factory = through(client);
        try (JMSContext context = factory.createContext(JMSContext.SESSION_TRANSACTED)) {
            Attempt commit = transactionOfTwoSendsAndOneReceive(context, in, out,
                    () -> proxy.when(Way.TO_BROKER, DISCHARGE, () -> proxy.freeze(Way.TO_CLIENT)));
            assertTrue(broker.awaitCount(out, 2, SOON), "out holds " + broker.count(out));
            proxy.cut();

            assertTrue(commit.endsWithin(SOON), commit.outcome());
            report("commit, discharge answer lost", client, commit.outcome());
            assertNotNull(commit.failure());
            assertEquals(2, broker.drain(out).size());
            assertEquals(0, broker.drain(in).size(), "the broker committed");
            assertFalse(isRolledBack(commit.failure()),
                    "§6.2.7: a commit that took effect is not a rollback: " + commit.outcome());
        }
    }

    @ParameterizedTest
    @EnumSource(value = Client.class, names = {"TASSIS", "QPID"})
    void aCommitWhoseDischargeIsLostFailsAndChangesNothing(Client client) throws Exception {
        String in = "discharge-lost-in-" + unique;
        String out = "discharge-lost-out-" + unique;
        ConnectionFactory factory = through(client);
        try (JMSContext context = factory.createContext(JMSContext.SESSION_TRANSACTED)) {
            Attempt commit = transactionOfTwoSendsAndOneReceive(context, in, out,
                    () -> proxy.when(Way.TO_BROKER, DISCHARGE, () -> proxy.freeze(Way.TO_BROKER)));
            assertTrue(proxy.awaitHeld(Way.TO_BROKER, SOON));
            proxy.cut();

            assertTrue(commit.endsWithin(SOON), commit.outcome());
            report("commit, discharge lost", client, commit.outcome());
            assertNotNull(commit.failure());
            assertEquals(0, broker.drain(out).size());
            assertEquals(1, broker.drain(in).size());
        }
    }

    private Attempt transactionOfTwoSendsAndOneReceive(JMSContext context, String in, String out,
            Attempt.Action beforeCommit) throws Exception {
        context.createProducer().send(context.createQueue(in), "work");
        context.commit();
        assertEquals("work", context.createConsumer(context.createQueue(in)).receiveBody(String.class, SOON));
        Queue results = context.createQueue(out);
        context.createProducer().send(results, "one").send(results, "two");
        beforeCommit.run();
        return Attempt.to(context::commit);
    }

    /** A commit of receipts only: what it asks never reaches the broker. */
    @Disabled("BUG.md T-055")
    @ParameterizedTest
    @EnumSource(Client.class)
    void aCommitOfReceiptsThatReturnsHasConsumedThem(Client client) throws Exception {
        String queue = "commit-receipts-" + unique;
        try (JMSContext context = through(client).createContext(JMSContext.SESSION_TRANSACTED)) {
            context.createProducer().send(context.createQueue(queue), "once");
            context.commit();
            assertEquals("once",
                    context.createConsumer(context.createQueue(queue)).receiveBody(String.class, SOON));
            proxy.freeze(Way.TO_BROKER);
            Attempt commit = Attempt.to(context::commit);
            boolean returnedBeforeTheCut = commit.endsWithin(1_000);
            proxy.cut();

            assertTrue(commit.endsWithin(SOON), commit.outcome());
            int left = broker.drain(queue).size();
            report("commit of receipts, request lost", client,
                    commit.outcome() + (returnedBeforeTheCut ? " (before the cut)" : "") + ", queue holds " + left);
            assertEquals(1, left, "the request never arrived");
            assertNotNull(commit.failure(), "§6.2.7: a commit that returns has committed, and this one has not");
        }
    }

    // ---- acknowledge (§6.2.10) ------------------------------------------------------------

    /** Recorded, not judged: §6.2.10 lets a failure redeliver; Qpid JMS is the point of comparison. */
    @ParameterizedTest
    @EnumSource(Client.class)
    void anAcknowledgeThatNeverArrivesLeavesTheMessage(Client client) throws Exception {
        String queue = "acknowledge-" + unique;
        try (JMSContext context = through(client).createContext(JMSContext.CLIENT_ACKNOWLEDGE)) {
            context.createProducer().send(context.createQueue(queue), "once");
            JMSConsumer consumer = context.createConsumer(context.createQueue(queue));
            Message received = consumer.receive(SOON);
            proxy.freeze(Way.TO_BROKER);
            Attempt acknowledge = Attempt.to(received::acknowledge);
            acknowledge.endsWithin(1_000);
            proxy.cut();

            assertTrue(acknowledge.endsWithin(SOON), acknowledge.outcome());
            int left = broker.drain(queue).size();
            report("acknowledge, request lost", client, acknowledge.outcome() + ", queue holds " + left);
            assertEquals(1, left);
        }
    }

    /** Whether a failure says the transaction was rolled back, in either API. */
    private static boolean isRolledBack(Throwable failure) {
        return failure instanceof TransactionRolledBackException
                || failure instanceof jakarta.jms.TransactionRolledBackRuntimeException;
    }
}
