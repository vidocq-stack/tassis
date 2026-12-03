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
package io.vidocq.tassis.jta;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.vidocq.mansart.transactions.core.MansartTransactionManager;
import io.vidocq.tassis.core.TassisConnectionFactory;
import jakarta.jms.ConnectionFactory;
import jakarta.jms.JMSContext;
import jakarta.jms.Queue;
import jakarta.transaction.RollbackException;
import jakarta.transaction.SystemException;
import jakarta.transaction.TransactionManager;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import javax.transaction.xa.XAException;
import javax.transaction.xa.XAResource;
import javax.transaction.xa.Xid;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** A second resource that fails, and the timeout of a transaction. */
@Timeout(30)
class JtaOutcomeTest {

    /** A resource that votes or fails as told. */
    private record Failing(int atPrepare, int atCommit) implements XAResource {

        private static XAException failure(int code) {
            XAException failure = new XAException("told to fail");
            failure.errorCode = code;
            return failure;
        }

        @Override
        public int prepare(Xid xid) throws XAException {
            if (atPrepare != 0) {
                throw failure(atPrepare);
            }
            return XA_OK;
        }

        @Override
        public void commit(Xid xid, boolean onePhase) throws XAException {
            if (atCommit != 0) {
                throw failure(atCommit);
            }
        }

        @Override
        public void start(Xid xid, int flags) {
            // Accepted.
        }

        @Override
        public void end(Xid xid, int flags) {
            // Accepted.
        }

        @Override
        public void rollback(Xid xid) {
            // Accepted.
        }

        @Override
        public void forget(Xid xid) {
            // Nothing to forget.
        }

        @Override
        public Xid[] recover(int flag) {
            return new Xid[0];
        }

        @Override
        public boolean isSameRM(XAResource other) {
            return other == this;
        }

        @Override
        public int getTransactionTimeout() {
            return 0;
        }

        @Override
        public boolean setTransactionTimeout(int seconds) {
            return false;
        }
    }

    private final TransactionManager transactions = new MansartTransactionManager();
    private ConnectionFactory factory;
    private JMSContext reader;
    private Queue queue;

    @BeforeEach
    void connect() {
        TassisConnectionFactory plain = new TassisConnectionFactory("jta-" + UUID.randomUUID());
        factory = TassisJta.over(plain, transactions);
        reader = plain.createContext();
        queue = reader.createQueue("orders");
    }

    @AfterEach
    void disconnect() throws Exception {
        if (transactions.getTransaction() != null) {
            transactions.rollback();
        }
        reader.close();
    }

    private String next() {
        try (var consumer = reader.createConsumer(queue)) {
            return consumer.receiveBody(String.class, 200);
        }
    }

    private void sendAndEnlist(boolean tassisFirst, XAResource other) throws Exception {
        if (!tassisFirst) {
            transactions.getTransaction().enlistResource(other);
        }
        try (JMSContext context = factory.createContext()) {
            context.createProducer().send(queue, "one");
        }
        if (tassisFirst) {
            transactions.getTransaction().enlistResource(other);
        }
    }

    @Test
    void tassisIsCommittedWhenALaterResourceFailsInPhaseTwo() throws Exception {
        transactions.begin();
        sendAndEnlist(true, new Failing(0, XAException.XAER_RMFAIL));

        assertThrows(SystemException.class, transactions::commit);

        assertEquals("one", next());
    }

    @Test
    void tassisIsCommittedWhenAnEarlierResourceFailsInPhaseTwo() throws Exception {
        transactions.begin();
        sendAndEnlist(false, new Failing(0, XAException.XAER_RMFAIL));

        assertThrows(SystemException.class, transactions::commit);

        assertEquals("one", next());
    }

    @Test
    void tassisIsRolledBackWhenTheOtherResourceVotesRollback() throws Exception {
        transactions.begin();
        sendAndEnlist(true, new Failing(XAException.XA_RBROLLBACK, 0));

        assertThrows(RollbackException.class, transactions::commit);

        assertNull(next());
    }

    @Test
    void aTransactionThatTimesOutGivesBackAndDropsEverything() throws Exception {
        reader.createProducer().send(queue, "in");
        transactions.setTransactionTimeout(1);
        transactions.begin();
        try (JMSContext context = factory.createContext(); var consumer = context.createConsumer(queue)) {
            assertEquals("in", consumer.receiveBody(String.class, 2_000));
            context.createProducer().send(queue, "before");
            // Nothing releases the latch: this only lets the deadline pass.
            assertEquals(false, new CountDownLatch(1).await(1_300, TimeUnit.MILLISECONDS));
            context.createProducer().send(queue, "after");
        }

        assertThrows(RollbackException.class, transactions::commit);

        assertEquals("in", next());
        assertNull(next());
    }
}
