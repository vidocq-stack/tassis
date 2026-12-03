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
package io.vidocq.tassis.core;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.Queue;
import jakarta.jms.Session;
import jakarta.jms.TemporaryQueue;
import jakarta.jms.TextMessage;
import jakarta.jms.Topic;
import jakarta.jms.TransactionInProgressException;
import jakarta.jms.TransactionInProgressRuntimeException;
import jakarta.jms.XAConnection;
import jakarta.jms.XAJMSContext;
import jakarta.jms.XAQueueConnection;
import jakarta.jms.XAQueueSession;
import jakarta.jms.XASession;
import jakarta.jms.XATopicConnection;
import jakarta.jms.XATopicSession;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import javax.transaction.xa.XAException;
import javax.transaction.xa.XAResource;
import javax.transaction.xa.Xid;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Distributed transactions (Jakarta Messaging 3.1 chapter 11, "JTS support"): the XA variants
 * of the connection factory, connection, session and context, and the {@code XAResource} a
 * transaction manager drives. The TCK has no test for them: this is the proof.
 */
class DistributedTransactionTest {

    private static final long SOON = 5_000;

    /** A transaction branch identifier as a transaction manager makes them. */
    private record TestXid(int formatId, byte[] globalId, byte[] branch) implements Xid {

        static TestXid of(String global, int branch) {
            return new TestXid(4711, global.getBytes(), new byte[] {(byte) branch});
        }

        @Override
        public int getFormatId() {
            return formatId;
        }

        @Override
        public byte[] getGlobalTransactionId() {
            return globalId.clone();
        }

        @Override
        public byte[] getBranchQualifier() {
            return branch.clone();
        }
    }

    private TassisConnectionFactory factory;
    private Connection plain;
    private XAConnection connection;
    private XASession session;
    private XAResource resource;
    private Queue queue;
    private final Xid xid = TestXid.of("global-1", 1);

    @BeforeEach
    void connect() throws JMSException {
        factory = new TassisConnectionFactory("test-" + UUID.randomUUID());
        plain = factory.createConnection();
        plain.start();
        connection = factory.createXAConnection();
        connection.start();
        session = connection.createXASession();
        resource = session.getXAResource();
        queue = session.createQueue("orders");
    }

    @AfterEach
    void disconnect() throws JMSException {
        connection.close();
        plain.close();
    }

    private void send(String... texts) throws JMSException {
        try (Session sender = plain.createSession()) {
            for (String text : texts) {
                sender.createProducer(queue).send(sender.createTextMessage(text));
            }
        }
    }

    private void sendInBranch(String text) throws JMSException {
        session.createProducer(queue).send(session.createTextMessage(text));
    }

    private static String text(Message message) throws JMSException {
        return message == null ? null : ((TextMessage) message).getText();
    }

    /** What is on the queue for anybody to take, read through a session that acknowledges it. */
    private String next() throws JMSException {
        return next(plain, queue);
    }

    private static String next(Connection from, Queue queue) throws JMSException {
        try (Session reader = from.createSession()) {
            return text(reader.createConsumer(queue).receive(200));
        }
    }

    private static void assertXa(int errorCode, org.junit.jupiter.api.function.Executable call) {
        XAException failure = assertThrows(XAException.class, call);
        assertEquals(errorCode, failure.errorCode, "error code of " + failure);
    }

    private static void assertRolledBack(org.junit.jupiter.api.function.Executable call) {
        XAException failure = assertThrows(XAException.class, call);
        assertTrue(failure.errorCode >= XAException.XA_RBBASE && failure.errorCode <= XAException.XA_RBEND,
                "a rollback code, not " + failure.errorCode);
    }

    // ---- one phase ----------------------------------------------------------

    @Test
    void sendsOfABranchAreInvisibleUntilItCommits() throws Exception {
        resource.start(xid, XAResource.TMNOFLAGS);
        sendInBranch("one");
        resource.end(xid, XAResource.TMSUCCESS);
        assertNull(next());

        resource.commit(xid, true);

        assertEquals("one", next());
    }

    @Test
    void whatABranchConsumedIsGivenBackByItsRollback() throws Exception {
        send("one");
        resource.start(xid, XAResource.TMNOFLAGS);
        assertEquals("one", text(session.createConsumer(queue).receive(SOON)));
        sendInBranch("reply");
        resource.end(xid, XAResource.TMSUCCESS);
        assertNull(next());

        resource.rollback(xid);

        try (Session reader = plain.createSession()) {
            MessageConsumer consumer = reader.createConsumer(queue);
            Message again = consumer.receive(SOON);
            assertEquals("one", text(again));
            assertTrue(again.getJMSRedelivered());
            assertNull(consumer.receive(200), "the send of the branch was dropped");
        }
    }

    @Test
    void whatABranchConsumedIsGoneOnceItCommits() throws Exception {
        send("one");
        resource.start(xid, XAResource.TMNOFLAGS);
        assertEquals("one", text(session.createConsumer(queue).receive(SOON)));
        resource.end(xid, XAResource.TMSUCCESS);
        resource.commit(xid, true);

        connection.close();

        assertNull(next());
    }

    // ---- two phases -----------------------------------------------------------

    @Test
    void aPreparedBranchShowsNothingUntilTheDecision() throws Exception {
        send("one");
        resource.start(xid, XAResource.TMNOFLAGS);
        assertEquals("one", text(session.createConsumer(queue).receive(SOON)));
        sendInBranch("reply");
        resource.end(xid, XAResource.TMSUCCESS);

        assertEquals(XAResource.XA_OK, resource.prepare(xid));
        assertNull(next(), "neither the send nor the consumed message is visible");

        resource.commit(xid, false);

        assertEquals("reply", next());
        assertNull(next());
    }

    @Test
    void aPreparedBranchCanStillBeRolledBack() throws Exception {
        send("one");
        resource.start(xid, XAResource.TMNOFLAGS);
        assertEquals("one", text(session.createConsumer(queue).receive(SOON)));
        sendInBranch("reply");
        resource.end(xid, XAResource.TMSUCCESS);
        resource.prepare(xid);

        resource.rollback(xid);

        assertEquals("one", next());
        assertNull(next());
    }

    @Test
    void aBranchThatDidNothingVotesReadOnlyAndIsForgotten() throws Exception {
        resource.start(xid, XAResource.TMNOFLAGS);
        resource.end(xid, XAResource.TMSUCCESS);

        assertEquals(XAResource.XA_RDONLY, resource.prepare(xid));

        assertXa(XAException.XAER_NOTA, () -> resource.commit(xid, false));
    }

    @Test
    void aBranchThatCannotCommitVotesRollbackAndGivesBackWhatItConsumed() throws Exception {
        send("one");
        TemporaryQueue gone = session.createTemporaryQueue();
        resource.start(xid, XAResource.TMNOFLAGS);
        assertEquals("one", text(session.createConsumer(queue).receive(SOON)));
        session.createProducer(gone).send(session.createTextMessage("lost"));
        resource.end(xid, XAResource.TMSUCCESS);
        gone.delete();

        assertRolledBack(() -> resource.prepare(xid));

        assertEquals("one", next());
        assertXa(XAException.XAER_NOTA, () -> resource.rollback(xid));
    }

    // ---- prepared branches belong to the broker --------------------------------

    @Test
    void aPreparedBranchOutlivesItsConnectionAndIsRecoveredByAnother() throws Exception {
        send("one");
        resource.start(xid, XAResource.TMNOFLAGS);
        assertEquals("one", text(session.createConsumer(queue).receive(SOON)));
        sendInBranch("reply");
        resource.end(xid, XAResource.TMSUCCESS);
        resource.prepare(xid);
        connection.close();
        assertNull(next(), "closing the connection decides nothing for a prepared branch");

        try (XAConnection other = factory.createXAConnection()) {
            XAResource recovering = other.createXASession().getXAResource();
            Xid[] prepared = recovering.recover(XAResource.TMSTARTRSCAN | XAResource.TMENDRSCAN);
            assertEquals(1, prepared.length);
            assertEquals(xid.getFormatId(), prepared[0].getFormatId());
            assertArrayEquals(xid.getGlobalTransactionId(), prepared[0].getGlobalTransactionId());
            assertArrayEquals(xid.getBranchQualifier(), prepared[0].getBranchQualifier());
            assertEquals(0, recovering.recover(XAResource.TMNOFLAGS).length, "the scan was complete");

            recovering.commit(prepared[0], false);

            assertEquals(0, recovering.recover(XAResource.TMSTARTRSCAN).length);
        }
        assertEquals("reply", next());
        assertNull(next());
    }

    @Test
    void aPreparedBranchIsCommittedThroughTheResourceOfItsClosedConnection() throws Exception {
        send("one");
        resource.start(xid, XAResource.TMNOFLAGS);
        assertEquals("one", text(session.createConsumer(queue).receive(SOON)));
        sendInBranch("reply");
        resource.end(xid, XAResource.TMSUCCESS);
        resource.prepare(xid);
        connection.close();

        resource.commit(xid, false);

        assertEquals("reply", next());
        assertNull(next());
    }

    @Test
    void aPreparedBranchIsRolledBackThroughTheResourceOfItsClosedSession() throws Exception {
        send("one");
        resource.start(xid, XAResource.TMNOFLAGS);
        assertEquals("one", text(session.createConsumer(queue).receive(SOON)));
        resource.end(xid, XAResource.TMSUCCESS);
        resource.prepare(xid);
        session.close();

        resource.rollback(xid);

        assertEquals("one", next());
    }

    @Test
    void aReceiveThatWaitedWhileItsSessionJoinedABranchBelongsToThatBranch() throws Exception {
        MessageConsumer consumer = session.createConsumer(queue);
        java.util.concurrent.CompletableFuture<String> received = new java.util.concurrent.CompletableFuture<>();
        Thread receiver = Thread.ofVirtual().start(() -> {
            try {
                received.complete(text(consumer.receive(SOON)));
            } catch (JMSException e) {
                received.completeExceptionally(e);
            }
        });
        // The receive is waiting, outside any branch, when the transaction manager starts one.
        while (receiver.getState() != Thread.State.WAITING && receiver.getState() != Thread.State.TIMED_WAITING) {
            Thread.onSpinWait();
        }
        resource.start(xid, XAResource.TMNOFLAGS);
        send("one");
        assertEquals("one", received.get(SOON, java.util.concurrent.TimeUnit.MILLISECONDS));
        resource.end(xid, XAResource.TMSUCCESS);

        resource.rollback(xid);

        assertEquals("one", next(), "the message was received in the branch, and its rollback gives it back");
    }

    @Test
    void aReceiveThatWaitedWhileItsSessionLeftItsBranchIsAcknowledgedAtOnce() throws Exception {
        MessageConsumer consumer = session.createConsumer(queue);
        resource.start(xid, XAResource.TMNOFLAGS);
        java.util.concurrent.CompletableFuture<String> received = new java.util.concurrent.CompletableFuture<>();
        Thread receiver = Thread.ofVirtual().start(() -> {
            try {
                received.complete(text(consumer.receive(SOON)));
            } catch (JMSException e) {
                received.completeExceptionally(e);
            }
        });
        while (receiver.getState() != Thread.State.WAITING && receiver.getState() != Thread.State.TIMED_WAITING) {
            Thread.onSpinWait();
        }
        resource.end(xid, XAResource.TMSUCCESS);
        send("one");
        assertEquals("one", received.get(SOON, java.util.concurrent.TimeUnit.MILLISECONDS));

        resource.rollback(xid);
        connection.close();

        assertNull(next(), "received outside the branch: acknowledged, and held by nobody");
    }

    @Test
    void aRecoveredBranchCanBeRolledBack() throws Exception {
        send("one");
        resource.start(xid, XAResource.TMNOFLAGS);
        assertEquals("one", text(session.createConsumer(queue).receive(SOON)));
        resource.end(xid, XAResource.TMSUCCESS);
        resource.prepare(xid);
        connection.close();

        try (XAConnection other = factory.createXAConnection()) {
            other.createXASession().getXAResource().rollback(xid);
        }

        assertEquals("one", next());
    }

    @Test
    void aBranchThatIsNotPreparedIsRolledBackWithItsConnection() throws Exception {
        send("one");
        resource.start(xid, XAResource.TMNOFLAGS);
        assertEquals("one", text(session.createConsumer(queue).receive(SOON)));
        sendInBranch("reply");
        resource.end(xid, XAResource.TMSUCCESS);

        connection.close();

        assertEquals("one", next());
        assertNull(next());
        try (XAConnection other = factory.createXAConnection()) {
            XAResource later = other.createXASession().getXAResource();
            assertEquals(0, later.recover(XAResource.TMSTARTRSCAN).length);
            assertXa(XAException.XAER_NOTA, () -> later.commit(xid, false));
        }
    }

    @Test
    void closingTheSessionRollsBackItsBranchesEvenSuspended() throws Exception {
        send("one");
        Xid second = TestXid.of("global-2", 1);
        resource.start(xid, XAResource.TMNOFLAGS);
        assertEquals("one", text(session.createConsumer(queue).receive(SOON)));
        resource.end(xid, XAResource.TMSUSPEND);
        resource.start(second, XAResource.TMNOFLAGS);
        sendInBranch("never");

        session.close();

        assertEquals("one", next());
        assertNull(next());
    }

    // ---- association ---------------------------------------------------------

    @Test
    void aSuspendedBranchKeepsItsWorkWhileTheSessionWorksForAnother() throws Exception {
        Xid second = TestXid.of("global-2", 1);
        resource.start(xid, XAResource.TMNOFLAGS);
        sendInBranch("a");
        resource.end(xid, XAResource.TMSUSPEND);

        resource.start(second, XAResource.TMNOFLAGS);
        sendInBranch("b");
        resource.end(second, XAResource.TMSUCCESS);
        resource.commit(second, true);
        assertEquals("b", next());
        assertNull(next());

        resource.start(xid, XAResource.TMRESUME);
        sendInBranch("c");
        resource.end(xid, XAResource.TMSUCCESS);
        resource.commit(xid, true);
        assertEquals("a", next());
        assertEquals("c", next());
    }

    @Test
    void aBranchThatEndedCanBeJoinedAgain() throws Exception {
        resource.start(xid, XAResource.TMNOFLAGS);
        sendInBranch("a");
        resource.end(xid, XAResource.TMSUCCESS);
        resource.start(xid, XAResource.TMJOIN);
        sendInBranch("b");
        resource.end(xid, XAResource.TMSUCCESS);

        resource.commit(xid, true);

        assertEquals("a", next());
        assertEquals("b", next());
    }

    @Test
    void aBranchEndedInFailureCanOnlyRollBack() throws Exception {
        send("one");
        resource.start(xid, XAResource.TMNOFLAGS);
        assertEquals("one", text(session.createConsumer(queue).receive(SOON)));
        sendInBranch("reply");
        resource.end(xid, XAResource.TMFAIL);

        assertRolledBack(() -> resource.prepare(xid));

        assertEquals("one", next());
        assertNull(next());
        assertXa(XAException.XAER_NOTA, () -> resource.commit(xid, true));
    }

    @Test
    void outsideABranchTheSessionSendsAtOnceAndAcknowledgesWhatItReceives() throws Exception {
        send("one");

        assertEquals("one", text(session.createConsumer(queue).receive(SOON)));
        sendInBranch("at once");

        assertEquals("at once", next());
        connection.close();
        assertNull(next(), "the message received outside a branch was acknowledged");
    }

    @Test
    void theSessionCannotCommitByItself() throws Exception {
        assertTrue(session.getTransacted());
        assertEquals(Session.SESSION_TRANSACTED, session.getAcknowledgeMode());
        assertThrows(TransactionInProgressException.class, session::commit);
        assertThrows(TransactionInProgressException.class, session::rollback);
        assertThrows(TransactionInProgressException.class, () -> session.getSession().commit());
        assertSame(resource, session.getXAResource());
    }

    @Test
    void eachSessionIsAResourceManagerOfItsOwn() throws Exception {
        XAResource other = connection.createXASession().getXAResource();

        assertTrue(resource.isSameRM(resource));
        assertFalse(resource.isSameRM(other));
    }

    // ---- what a transaction manager must not do ---------------------------------

    @Test
    void protocolErrorsAreReportedWithTheirXaCode() throws Exception {
        Xid unknown = TestXid.of("unknown", 1);
        assertXa(XAException.XAER_NOTA, () -> resource.end(unknown, XAResource.TMSUCCESS));
        assertXa(XAException.XAER_NOTA, () -> resource.prepare(unknown));
        assertXa(XAException.XAER_NOTA, () -> resource.commit(unknown, true));
        assertXa(XAException.XAER_NOTA, () -> resource.commit(unknown, false));
        assertXa(XAException.XAER_NOTA, () -> resource.rollback(unknown));
        assertXa(XAException.XAER_NOTA, () -> resource.forget(unknown));
        assertXa(XAException.XAER_NOTA, () -> resource.start(unknown, XAResource.TMJOIN));
        assertXa(XAException.XAER_NOTA, () -> resource.start(unknown, XAResource.TMRESUME));
        assertXa(XAException.XAER_INVAL, () -> resource.start(unknown, XAResource.TMSUCCESS));
        assertXa(XAException.XAER_INVAL, () -> resource.start(null, XAResource.TMNOFLAGS));
        assertXa(XAException.XAER_INVAL, () -> resource.recover(XAResource.TMSUSPEND));

        resource.start(xid, XAResource.TMNOFLAGS);
        assertXa(XAException.XAER_DUPID, () -> resource.start(xid, XAResource.TMNOFLAGS));
        assertXa(XAException.XAER_PROTO, () -> resource.start(unknown, XAResource.TMNOFLAGS));
        assertXa(XAException.XAER_PROTO, () -> resource.prepare(xid));
        assertXa(XAException.XAER_PROTO, () -> resource.commit(xid, true));
        assertXa(XAException.XAER_INVAL, () -> resource.end(xid, XAResource.TMJOIN));
        resource.end(xid, XAResource.TMSUCCESS);

        assertXa(XAException.XAER_PROTO, () -> resource.end(xid, XAResource.TMSUCCESS));
        assertXa(XAException.XAER_PROTO, () -> resource.start(xid, XAResource.TMRESUME));
        assertXa(XAException.XAER_PROTO, () -> resource.commit(xid, false));
        resource.rollback(xid);
    }

    @Test
    void whatAPreparedBranchRefusesIsReportedWithItsXaCode() throws Exception {
        resource.start(xid, XAResource.TMNOFLAGS);
        sendInBranch("one");
        resource.end(xid, XAResource.TMSUCCESS);
        resource.prepare(xid);

        assertXa(XAException.XAER_DUPID, () -> resource.start(xid, XAResource.TMNOFLAGS));
        assertXa(XAException.XAER_PROTO, () -> resource.prepare(xid));
        assertXa(XAException.XAER_PROTO, () -> resource.commit(xid, true));
        resource.rollback(xid);
    }

    // ---- transaction timeout ---------------------------------------------------

    @Test
    void aBranchLeftOpenPastItsTimeoutIsRolledBack() throws Exception {
        assertEquals(0, resource.getTransactionTimeout());
        assertTrue(resource.setTransactionTimeout(1));
        assertEquals(1, resource.getTransactionTimeout());
        assertXa(XAException.XAER_INVAL, () -> resource.setTransactionTimeout(-1));
        send("one");
        resource.start(xid, XAResource.TMNOFLAGS);
        assertEquals("one", text(session.createConsumer(queue).receive(SOON)));

        try (Session reader = plain.createSession()) {
            assertEquals("one", text(reader.createConsumer(queue).receive(SOON)),
                    "given back at the deadline, with the branch still associated");
        }

        sendInBranch("too late");
        assertXa(XAException.XA_RBTIMEOUT, () -> resource.end(xid, XAResource.TMSUCCESS));
        assertXa(XAException.XA_RBTIMEOUT, () -> resource.prepare(xid));
        assertNull(next(), "what the branch did after its deadline is dropped too");
        assertXa(XAException.XAER_NOTA, () -> resource.rollback(xid));
    }

    @Test
    void aPreparedBranchNeverTimesOut() throws Exception {
        resource.setTransactionTimeout(1);
        resource.start(xid, XAResource.TMNOFLAGS);
        sendInBranch("one");
        resource.end(xid, XAResource.TMSUCCESS);
        resource.prepare(xid);

        // Lets the deadline pass: nothing is expected to release the latch.
        assertFalse(new CountDownLatch(1).await(1_500, TimeUnit.MILLISECONDS));

        resource.commit(xid, false);
        assertEquals("one", next());
    }

    // ---- two resources and a coordinator ------------------------------------------

    /** The least a transaction manager does: one branch per resource, then two phases. */
    private static final class Coordinator {

        private final String global = "global-" + UUID.randomUUID();
        private final List<XAResource> resources = new ArrayList<>();
        private final List<Xid> branches = new ArrayList<>();

        void enlist(XAResource resource) throws XAException {
            Xid branch = TestXid.of(global, resources.size() + 1);
            resource.start(branch, XAResource.TMNOFLAGS);
            resources.add(resource);
            branches.add(branch);
        }

        /** Ends and prepares every branch; returns whether all of them voted to commit. */
        boolean prepare() throws XAException {
            for (int i = 0; i < resources.size(); i++) {
                resources.get(i).end(branches.get(i), XAResource.TMSUCCESS);
            }
            boolean commit = true;
            List<XAResource> prepared = new ArrayList<>();
            List<Xid> preparedBranches = new ArrayList<>();
            for (int i = 0; i < resources.size(); i++) {
                try {
                    resources.get(i).prepare(branches.get(i));
                    prepared.add(resources.get(i));
                    preparedBranches.add(branches.get(i));
                } catch (XAException _) {
                    // A rollback vote: that branch is rolled back and forgotten already.
                    commit = false;
                }
            }
            if (!commit) {
                for (int i = 0; i < prepared.size(); i++) {
                    prepared.get(i).rollback(preparedBranches.get(i));
                }
            }
            return commit;
        }

        void commit() throws XAException {
            for (int i = 0; i < resources.size(); i++) {
                resources.get(i).commit(branches.get(i), false);
            }
        }
    }

    @Test
    void twoBrokersCommitTogether() throws Exception {
        TassisConnectionFactory elsewhere = new TassisConnectionFactory("test-" + UUID.randomUUID());
        try (XAConnection second = elsewhere.createXAConnection(); Connection reader = elsewhere.createConnection()) {
            reader.start();
            XASession there = second.createXASession();
            Queue invoices = there.createQueue("invoices");
            Coordinator coordinator = new Coordinator();
            coordinator.enlist(resource);
            coordinator.enlist(there.getXAResource());
            sendInBranch("order");
            there.createProducer(invoices).send(there.createTextMessage("invoice"));

            assertTrue(coordinator.prepare());
            assertNull(next());
            assertNull(next(reader, invoices));
            coordinator.commit();

            assertEquals("order", next());
            assertEquals("invoice", next(reader, invoices));
        }
    }

    @Test
    void oneRollbackVoteRollsBackTheOtherBroker() throws Exception {
        TassisConnectionFactory elsewhere = new TassisConnectionFactory("test-" + UUID.randomUUID());
        try (XAConnection second = elsewhere.createXAConnection()) {
            XASession there = second.createXASession();
            TemporaryQueue gone = there.createTemporaryQueue();
            Coordinator coordinator = new Coordinator();
            coordinator.enlist(resource);
            coordinator.enlist(there.getXAResource());
            sendInBranch("order");
            there.createProducer(gone).send(there.createTextMessage("lost"));
            gone.delete();

            assertFalse(coordinator.prepare());

            assertNull(next());
            assertEquals(0, resource.recover(XAResource.TMSTARTRSCAN).length);
        }
    }

    @Test
    void aCoordinatorThatFailsBetweenThePhasesFinishesAfterRecovery() throws Exception {
        TassisConnectionFactory elsewhere = new TassisConnectionFactory("test-" + UUID.randomUUID());
        Queue invoices;
        try (XAConnection second = elsewhere.createXAConnection()) {
            XASession there = second.createXASession();
            invoices = there.createQueue("invoices");
            send("request");
            Coordinator coordinator = new Coordinator();
            coordinator.enlist(resource);
            coordinator.enlist(there.getXAResource());
            assertEquals("request", text(session.createConsumer(queue).receive(SOON)));
            there.createProducer(invoices).send(there.createTextMessage("invoice"));
            assertTrue(coordinator.prepare());
            // The coordinator dies here, with its decision to commit, and its connections with it.
            connection.close();
        }
        try (Connection reader = elsewhere.createConnection()) {
            reader.start();
            assertNull(next(), "the consumed request is not redelivered while its branch is in doubt");
            assertNull(next(reader, invoices), "the invoice is not visible while its branch is in doubt");

            for (TassisConnectionFactory broker : List.of(factory, elsewhere)) {
                try (XAConnection recovering = broker.createXAConnection()) {
                    XAResource recovered = recovering.createXASession().getXAResource();
                    Xid[] inDoubt = recovered.recover(XAResource.TMSTARTRSCAN);
                    assertEquals(1, inDoubt.length);
                    recovered.commit(inDoubt[0], false);
                }
            }

            assertNull(next(), "the request was consumed for good");
            assertEquals("invoice", next(reader, invoices));
        }
    }

    // ---- the other XA objects of chapter 11 -----------------------------------------

    @Test
    void theContextOfTheSimplifiedApiWorksInABranch() throws Exception {
        try (XAJMSContext context = factory.createXAContext()) {
            XAResource contextResource = context.getXAResource();
            assertTrue(context.getTransacted());
            assertThrows(TransactionInProgressRuntimeException.class, context::commit);
            assertThrows(TransactionInProgressRuntimeException.class, context::rollback);
            assertSame(context, context.getContext());

            contextResource.start(xid, XAResource.TMNOFLAGS);
            context.createProducer().send(queue, "from a context");
            contextResource.end(xid, XAResource.TMSUCCESS);
            assertNull(next());
            contextResource.commit(xid, true);

            assertEquals("from a context", next());
        }
    }

    @Test
    void theQueueAndTopicVariantsAreXaToo() throws Exception {
        try (XAQueueConnection queues = factory.createXAQueueConnection();
                XATopicConnection topics = factory.createXATopicConnection()) {
            XAQueueSession queueSession = queues.createXAQueueSession();
            queueSession.getXAResource().start(xid, XAResource.TMNOFLAGS);
            queueSession.getQueueSession().createSender(queue).send(queueSession.createTextMessage("to a queue"));
            queueSession.getXAResource().end(xid, XAResource.TMSUCCESS);
            assertNull(next());
            queueSession.getXAResource().commit(xid, true);
            assertEquals("to a queue", next());

            topics.start();
            XATopicSession topicSession = topics.createXATopicSession();
            Topic news = topicSession.createTopic("news");
            try (Session listener = plain.createSession()) {
                MessageConsumer subscriber = listener.createConsumer(news);
                Xid publishing = TestXid.of("global-2", 1);
                topicSession.getXAResource().start(publishing, XAResource.TMNOFLAGS);
                topicSession.getTopicSession().createPublisher(news).publish(topicSession.createTextMessage("published"));
                topicSession.getXAResource().end(publishing, XAResource.TMSUCCESS);
                assertNull(subscriber.receive(200));
                assertEquals(XAResource.XA_OK, topicSession.getXAResource().prepare(publishing));
                topicSession.getXAResource().commit(publishing, false);

                assertEquals("published", text(subscriber.receive(SOON)));
            }
        }
    }

    @Test
    void aBrokerOfTheNetworkHasNoDistributedTransactions() {
        TassisConnectionFactory remote = TassisConnectionFactory.fromUrl("tassis:amqp://localhost:5672");

        JMSException refused = assertThrows(JMSException.class, remote::createXAConnection);

        assertTrue(refused.getMessage().contains("network"), refused.getMessage());
        assertThrows(jakarta.jms.JMSRuntimeException.class, remote::createXAContext);
    }

    @Test
    void anXidIsReadOnceAndComparedByContent() throws Exception {
        byte[] global = "mutable".getBytes();
        Xid mutable = new Xid() {
            @Override
            public int getFormatId() {
                return 1;
            }

            @Override
            public byte[] getGlobalTransactionId() {
                return global;
            }

            @Override
            public byte[] getBranchQualifier() {
                return new byte[] {1};
            }
        };
        resource.start(mutable, XAResource.TMNOFLAGS);
        sendInBranch("one");
        Arrays.fill(global, (byte) 0);
        Xid sameContent = new TestXid(1, "mutable".getBytes(), new byte[] {1});

        resource.end(sameContent, XAResource.TMSUCCESS);
        resource.commit(sameContent, true);

        assertEquals("one", next());
    }
}
