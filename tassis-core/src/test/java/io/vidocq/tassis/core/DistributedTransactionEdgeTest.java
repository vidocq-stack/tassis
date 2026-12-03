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

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.Queue;
import jakarta.jms.Session;
import jakarta.jms.TemporaryQueue;
import jakarta.jms.TextMessage;
import jakarta.jms.Topic;
import jakarta.jms.TopicSubscriber;
import jakarta.jms.XAConnection;
import jakarta.jms.XASession;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import javax.transaction.xa.XAException;
import javax.transaction.xa.XAResource;
import javax.transaction.xa.Xid;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;

/** Edge scenarios of distributed transactions. */
@Timeout(30)
class DistributedTransactionEdgeTest {

    private static final long SOON = 5_000;
    private static final long NOTHING = 200;

    private record TestXid(String name) implements Xid {

        @Override
        public int getFormatId() {
            return 4711;
        }

        @Override
        public byte[] getGlobalTransactionId() {
            return name.getBytes();
        }

        @Override
        public byte[] getBranchQualifier() {
            return new byte[] {1};
        }
    }

    private TassisConnectionFactory factory;
    private Connection plain;
    private XAConnection connection;
    private XASession session;
    private XAResource resource;
    private Queue queue;
    private final Xid xid = new TestXid("global-1");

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

    private void send(String text) throws JMSException {
        try (Session sender = plain.createSession()) {
            sender.createProducer(queue).send(sender.createTextMessage(text));
        }
    }

    private void sendInBranch(String text) throws JMSException {
        session.createProducer(queue).send(session.createTextMessage(text));
    }

    private static String text(Message message) throws JMSException {
        return message == null ? null : ((TextMessage) message).getText();
    }

    private String next() throws JMSException {
        try (Session reader = plain.createSession()) {
            return text(reader.createConsumer(queue).receive(NOTHING));
        }
    }

    private static void assertXa(int errorCode, Executable call) {
        XAException failure = assertThrows(XAException.class, call);
        assertEquals(errorCode, failure.errorCode, "error code of " + failure);
    }

    private static void pause(long millis) throws InterruptedException {
        // Nothing releases the latch: this only lets time pass.
        new CountDownLatch(1).await(millis, TimeUnit.MILLISECONDS);
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(SOON, TimeUnit.MILLISECONDS)) {
                throw new AssertionError("latch not released");
            }
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    // ---- rollback from outside while associated (T-006) ----------------

    @Test
    void sendAfterAnExternalRollbackDoesNotEscapeTheTransaction() throws Exception {
        resource.start(xid, XAResource.TMNOFLAGS);
        Thread manager = Thread.ofVirtual().start(() -> assertDoesNotFail(() -> resource.rollback(xid)));
        manager.join();

        sendInBranch("after the rollback");

        assertNull(next(), "sent by a session the transaction manager never ended");
    }

    @Test
    void aReceiveAfterAnExternalRollbackIsNotAcknowledgedAtOnce() throws Exception {
        send("one");
        resource.start(xid, XAResource.TMNOFLAGS);
        resource.rollback(xid);

        assertEquals("one", text(session.createConsumer(queue).receive(SOON)));
        session.close();

        assertEquals("one", next(), "received by a session the transaction manager never ended");
    }

    private static void assertDoesNotFail(Executable call) {
        try {
            call.execute();
        } catch (Throwable e) {
            throw new AssertionError(e);
        }
    }

    // ---- a delivery in progress in a listener at start ------------------

    /** Starts a branch while onMessage runs on a message delivered outside any branch. */
    private void startDuringOnMessage(Executable meanwhile) throws Throwable {
        CountDownLatch inside = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch returned = new CountDownLatch(1);
        MessageConsumer consumer = session.createConsumer(queue);
        consumer.setMessageListener(message -> {
            inside.countDown();
            await(release);
            returned.countDown();
        });
        send("outside");
        await(inside);
        meanwhile.execute();
        release.countDown();
        await(returned);
        consumer.close();
    }

    @Test
    void aMessageDeliveredBeforeStartIsNotPartOfTheBranch() throws Throwable {
        startDuringOnMessage(() -> resource.start(xid, XAResource.TMNOFLAGS));
        resource.end(xid, XAResource.TMSUCCESS);

        resource.rollback(xid);

        assertNull(next(), "delivered outside the branch: its rollback must not give it back");
    }

    @Test
    void aBranchThatDidNothingVotesReadOnlyWhateverAListenerWasDoing() throws Throwable {
        startDuringOnMessage(() -> {
            resource.start(xid, XAResource.TMNOFLAGS);
            resource.end(xid, XAResource.TMSUCCESS);
        });

        assertEquals(XAResource.XA_RDONLY, resource.prepare(xid));
    }

    @Test
    void aListenerFailingAfterABranchStartedHasItsMessageRedelivered() throws Exception {
        CountDownLatch inside = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch again = new CountDownLatch(1);
        AtomicBoolean redelivered = new AtomicBoolean();
        MessageConsumer consumer = session.createConsumer(queue);
        consumer.setMessageListener(message -> {
            if (inside.getCount() == 0) {
                redelivered.set(isRedelivered(message));
                again.countDown();
                return;
            }
            inside.countDown();
            await(release);
            throw new IllegalStateException("provoked");
        });
        send("outside");
        await(inside);
        resource.start(xid, XAResource.TMNOFLAGS);
        release.countDown();

        await(again);
        assertTrue(redelivered.get(), "the message the listener failed on, marked as redelivered");
        consumer.close();
        resource.end(xid, XAResource.TMSUCCESS);
        resource.rollback(xid);
    }

    @Test
    void endAfterAnExternalRollbackSaysSoAndDropsWhatFollowed() throws Exception {
        resource.start(xid, XAResource.TMNOFLAGS);
        resource.rollback(xid);
        sendInBranch("after the rollback");

        assertXa(XAException.XA_RBROLLBACK, () -> resource.end(xid, XAResource.TMSUCCESS));

        assertNull(next());
        assertXa(XAException.XAER_NOTA, () -> resource.rollback(xid));
        sendInBranch("outside any branch");
        assertEquals("outside any branch", next());
    }

    @Test
    void aBranchRolledBackFromOutsideIsUnknownToTheSecondPhase() throws Exception {
        resource.start(xid, XAResource.TMNOFLAGS);
        resource.rollback(xid);

        assertXa(XAException.XAER_NOTA, () -> resource.rollback(xid));
        assertXa(XAException.XAER_NOTA, () -> resource.prepare(xid));
        assertXa(XAException.XAER_NOTA, () -> resource.commit(xid, true));
        assertXa(XAException.XAER_NOTA, () -> resource.commit(xid, false));
    }

    @Test
    void aNewStartLeavesABranchRolledBackFromOutside() throws Exception {
        resource.start(xid, XAResource.TMNOFLAGS);
        resource.rollback(xid);
        sendInBranch("dropped");

        resource.start(xid, XAResource.TMNOFLAGS);
        sendInBranch("kept");
        resource.end(xid, XAResource.TMSUCCESS);
        resource.commit(xid, true);

        assertEquals("kept", next());
        assertNull(next());
    }

    private static boolean isRedelivered(Message message) {
        try {
            return message.getJMSRedelivered();
        } catch (JMSException e) {
            throw new IllegalStateException(e);
        }
    }

    // ---- unsubscribe and deletion while a prepared branch holds messages --

    private void reconnectAsAuditor() throws JMSException {
        connection.close();
        connection = factory.createXAConnection();
        connection.setClientID("auditor-" + UUID.randomUUID());
        connection.start();
        session = connection.createXASession();
        resource = session.getXAResource();
    }

    private TopicSubscriber consumeAndPrepareFromADurableSubscription(Topic topic) throws Exception {
        connection.stop();
        TopicSubscriber subscriber = session.createDurableSubscriber(topic, "audit");
        connection.start();
        try (Session sender = plain.createSession()) {
            sender.createProducer(topic).send(sender.createTextMessage("event"));
        }
        resource.start(xid, XAResource.TMNOFLAGS);
        assertEquals("event", text(subscriber.receive(SOON)));
        resource.end(xid, XAResource.TMSUCCESS);
        assertEquals(XAResource.XA_OK, resource.prepare(xid));
        subscriber.close();
        return subscriber;
    }

    @Test
    void unsubscribeIsRefusedWhileAPreparedBranchHoldsAMessage() throws Exception {
        reconnectAsAuditor();
        consumeAndPrepareFromADurableSubscription(session.createTopic("events"));

        assertThrows(JMSException.class, () -> session.unsubscribe("audit"),
                "Session.unsubscribe: erroneous while a consumed message is part of a pending transaction");
    }

    @Test
    void unsubscribeIsRefusedWhileAnUnpreparedBranchHoldsAMessage() throws Exception {
        reconnectAsAuditor();
        Topic topic = session.createTopic("events");
        TopicSubscriber subscriber = session.createDurableSubscriber(topic, "audit");
        try (Session sender = plain.createSession()) {
            sender.createProducer(topic).send(sender.createTextMessage("event"));
        }
        resource.start(xid, XAResource.TMNOFLAGS);
        assertEquals("event", text(subscriber.receive(SOON)));
        resource.end(xid, XAResource.TMSUCCESS);
        subscriber.close();

        assertThrows(JMSException.class, () -> session.unsubscribe("audit"));
    }

    @Test
    void aRollbackAfterARefusedUnsubscribeGivesTheMessageBack() throws Exception {
        reconnectAsAuditor();
        Topic topic = session.createTopic("events");
        consumeAndPrepareFromADurableSubscription(topic);
        assertThrows(JMSException.class, () -> session.unsubscribe("audit"));

        resource.rollback(xid);

        TopicSubscriber again = session.createDurableSubscriber(topic, "audit");
        assertEquals("event", text(again.receive(SOON)), "the rollback of a prepared branch loses nothing");
    }

    @Test
    void unsubscribeSucceedsOnceThePreparedBranchIsCommitted() throws Exception {
        reconnectAsAuditor();
        consumeAndPrepareFromADurableSubscription(session.createTopic("events"));

        resource.commit(xid, false);

        session.unsubscribe("audit");
    }

    @Test
    void aDurableSubscriptionIsNotReplacedWhileAPreparedBranchHoldsAMessage() throws Exception {
        reconnectAsAuditor();
        Topic topic = session.createTopic("events");
        consumeAndPrepareFromADurableSubscription(topic);

        assertThrows(JMSException.class, () -> session.createDurableSubscriber(topic, "audit", "1 = 1", false),
                "another selector deletes the subscription (§8.3), and the message with it");
        resource.rollback(xid);

        assertEquals("event", text(session.createDurableSubscriber(topic, "audit").receive(SOON)));
    }

    @Test
    void unsubscribeIsRefusedUntilTheMessageIsAcknowledged() throws Exception {
        plain.close();
        plain = factory.createConnection();
        plain.setClientID("client-" + UUID.randomUUID());
        plain.start();
        try (Session acknowledging = plain.createSession(Session.CLIENT_ACKNOWLEDGE)) {
            Topic topic = acknowledging.createTopic("events");
            TopicSubscriber subscriber = acknowledging.createDurableSubscriber(topic, "audit");
            try (Session sender = plain.createSession()) {
                sender.createProducer(topic).send(sender.createTextMessage("event"));
            }
            Message message = subscriber.receive(SOON);
            subscriber.close();
            assertThrows(JMSException.class, () -> acknowledging.unsubscribe("audit"));

            message.acknowledge();

            acknowledging.unsubscribe("audit");
        }
    }

    @Test
    void unsubscribeIsRefusedWhileALocalTransactionHoldsAMessage() throws Exception {
        plain.close();
        plain = factory.createConnection();
        plain.setClientID("local-" + UUID.randomUUID());
        plain.start();
        try (Session transacted = plain.createSession(Session.SESSION_TRANSACTED)) {
            Topic topic = transacted.createTopic("events");
            TopicSubscriber subscriber = transacted.createDurableSubscriber(topic, "audit");
            try (Session sender = plain.createSession()) {
                sender.createProducer(topic).send(sender.createTextMessage("event"));
            }
            assertEquals("event", text(subscriber.receive(SOON)));
            subscriber.close();

            assertThrows(JMSException.class, () -> transacted.unsubscribe("audit"));
        }
    }

    @Test
    void aTemporaryQueueDeletedUnderAPreparedBranchDoesNotBlockItsOutcome() throws Exception {
        TemporaryQueue temporary = session.createTemporaryQueue();
        try (Session sender = connection.createSession()) {
            sender.createProducer(temporary).send(sender.createTextMessage("held"));
        }
        MessageConsumer consumer = session.createConsumer(temporary);
        resource.start(xid, XAResource.TMNOFLAGS);
        assertEquals("held", text(consumer.receive(SOON)));
        session.createProducer(temporary).send(session.createTextMessage("sent"));
        sendInBranch("elsewhere");
        resource.end(xid, XAResource.TMSUCCESS);
        resource.prepare(xid);
        consumer.close();
        temporary.delete();

        resource.commit(xid, false);

        assertEquals("elsewhere", next());
        assertEquals(0, resource.recover(XAResource.TMSTARTRSCAN).length);
    }

    // ---- time-to-live and delivery delay, committed late ----------------

    @Test
    void timeToLiveRunsFromTheSendInABranch() throws Exception {
        resource.start(xid, XAResource.TMNOFLAGS);
        MessageProducer producer = session.createProducer(queue);
        producer.setTimeToLive(100);
        producer.send(session.createTextMessage("short-lived"));
        resource.end(xid, XAResource.TMSUCCESS);
        resource.prepare(xid);
        pause(300);

        resource.commit(xid, false);

        assertNull(next());
    }

    @Test
    void deliveryDelayRunsFromTheSendInABranch() throws Exception {
        resource.start(xid, XAResource.TMNOFLAGS);
        MessageProducer producer = session.createProducer(queue);
        producer.setDeliveryDelay(100);
        producer.send(session.createTextMessage("delayed"));
        resource.end(xid, XAResource.TMSUCCESS);
        resource.prepare(xid);
        pause(300);

        resource.commit(xid, false);

        assertEquals("delayed", next());
    }

    @Test
    void aMessageThatExpiredInAPreparedBranchIsNotGivenBack() throws Exception {
        try (Session sender = plain.createSession()) {
            MessageProducer producer = sender.createProducer(queue);
            producer.setTimeToLive(1_000);
            producer.send(sender.createTextMessage("short-lived"));
        }
        resource.start(xid, XAResource.TMNOFLAGS);
        assertEquals("short-lived", text(session.createConsumer(queue).receive(SOON)));
        resource.end(xid, XAResource.TMSUCCESS);
        resource.prepare(xid);
        pause(1_200);

        resource.rollback(xid);

        assertNull(next());
    }

    // ---- states, calls and codes ----------------------------------------

    private void prepareOneSend() throws Exception {
        resource.start(xid, XAResource.TMNOFLAGS);
        sendInBranch("prepared");
        resource.end(xid, XAResource.TMSUCCESS);
        assertEquals(XAResource.XA_OK, resource.prepare(xid));
    }

    @Test
    void startingTheXidOfAPreparedBranchIsADuplicate() throws Exception {
        prepareOneSend();
        try {
            assertXa(XAException.XAER_DUPID, () -> resource.start(xid, XAResource.TMNOFLAGS));
        } finally {
            resource.rollback(xid);
        }
    }

    @Test
    void aOnePhaseCommitOfAPreparedBranchIsAProtocolError() throws Exception {
        prepareOneSend();

        assertXa(XAException.XAER_PROTO, () -> resource.commit(xid, true));
    }

    @Test
    void preparingAPreparedBranchAgainIsAProtocolError() throws Exception {
        prepareOneSend();

        assertXa(XAException.XAER_PROTO, () -> resource.prepare(xid));
    }

    @Test
    void aSuspendedBranchCanBeEndedAndCommitted() throws Exception {
        resource.start(xid, XAResource.TMNOFLAGS);
        sendInBranch("one");
        resource.end(xid, XAResource.TMSUSPEND);
        assertXa(XAException.XAER_PROTO, () -> resource.end(xid, XAResource.TMSUSPEND));
        assertXa(XAException.XAER_PROTO, () -> resource.prepare(xid));
        assertXa(XAException.XAER_PROTO, () -> resource.start(xid, XAResource.TMJOIN));
        resource.end(xid, XAResource.TMSUCCESS);

        resource.commit(xid, true);

        assertEquals("one", next());
    }

    @Test
    void aTimeoutWhileSuspendedIsReportedAtEveryExit() throws Exception {
        send("one");
        resource.setTransactionTimeout(1);
        resource.start(xid, XAResource.TMNOFLAGS);
        assertEquals("one", text(session.createConsumer(queue).receive(SOON)));
        resource.end(xid, XAResource.TMSUSPEND);
        pause(1_300);
        assertEquals("one", next(), "given back at the deadline");

        resource.start(xid, XAResource.TMRESUME);
        sendInBranch("late");
        assertXa(XAException.XA_RBTIMEOUT, () -> resource.end(xid, XAResource.TMSUCCESS));
        assertXa(XAException.XA_RBTIMEOUT, () -> resource.commit(xid, true));

        assertNull(next());
        assertXa(XAException.XAER_NOTA, () -> resource.rollback(xid));
    }

    @Test
    void aTimeoutAfterEndIsReportedByPrepare() throws Exception {
        resource.setTransactionTimeout(1);
        resource.start(xid, XAResource.TMNOFLAGS);
        sendInBranch("one");
        resource.end(xid, XAResource.TMSUCCESS);
        pause(1_300);

        assertXa(XAException.XA_RBTIMEOUT, () -> resource.prepare(xid));
        assertNull(next());
    }

    // ---- closing during prepare and commit -------------------------------

    /** Whatever wins, the consumed message is either held by a prepared branch or back on its queue. */
    @RepeatedTest(200)
    void closingWhilePreparingLeavesNothingInLimbo() throws Exception {
        raceWithClose(() -> resource.prepare(xid), true);
    }

    @RepeatedTest(200)
    void closingWhileCommittingInOnePhaseLeavesNothingInLimbo() throws Exception {
        raceWithClose(() -> resource.commit(xid, true), false);
    }

    private void raceWithClose(Executable outcome, boolean twoPhases) throws Exception {
        send("in");
        resource.start(xid, XAResource.TMNOFLAGS);
        assertEquals("in", text(session.createConsumer(queue).receive(SOON)));
        sendInBranch("out");
        resource.end(xid, XAResource.TMSUCCESS);
        CountDownLatch go = new CountDownLatch(1);
        Throwable[] failure = new Throwable[1];
        Thread deciding = Thread.ofVirtual().start(() -> {
            await(go);
            try {
                outcome.execute();
            } catch (Throwable e) {
                failure[0] = e;
            }
        });
        Thread closing = Thread.ofVirtual().start(() -> {
            await(go);
            assertDoesNotFail(connection::close);
        });
        go.countDown();
        deciding.join();
        closing.join();

        if (failure[0] != null) {
            assertEquals(XAException.XAER_NOTA, ((XAException) failure[0]).errorCode, failure[0].toString());
            assertEquals("in", next());
        } else if (twoPhases) {
            assertNull(next());
            try (XAConnection other = factory.createXAConnection()) {
                other.createXASession().getXAResource().rollback(xid);
            }
            assertEquals("in", next());
        } else {
            assertEquals("out", next());
        }
        assertNull(next());
    }
}
