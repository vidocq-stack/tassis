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
import jakarta.jms.Connection;
import jakarta.jms.ConnectionFactory;
import jakarta.jms.IllegalStateRuntimeException;
import jakarta.jms.JMSContext;
import jakarta.jms.JMSException;
import jakarta.jms.JMSRuntimeException;
import jakarta.jms.Message;
import jakarta.jms.Queue;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;
import jakarta.jms.TransactionInProgressException;
import jakarta.jms.TransactionInProgressRuntimeException;
import jakarta.transaction.RollbackException;
import jakarta.transaction.TransactionManager;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.CompletableFuture;
import java.lang.reflect.Proxy;
import jakarta.jms.XAConnectionFactory;
import jakarta.jms.XAJMSContext;
import java.lang.reflect.Method;
import jakarta.transaction.Transaction;
import jakarta.transaction.Synchronization;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Enlistment of the sessions and contexts the application creates (§12.3). */
class TassisJtaTest {

    private final TransactionManager transactions = new MansartTransactionManager();
    private TassisConnectionFactory plain;
    private ConnectionFactory factory;
    private JMSContext reader;
    private Queue queue;

    @BeforeEach
    void connect() {
        plain = new TassisConnectionFactory("jta-" + UUID.randomUUID());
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

    private String next() throws JMSException {
        try (var consumer = reader.createConsumer(queue)) {
            Message message = consumer.receive(200);
            return message == null ? null : ((TextMessage) message).getText();
        }
    }

    @Test
    void aContextClosedBeforeTheCommitSendsAtTheCommit() throws Exception {
        transactions.begin();
        try (JMSContext context = factory.createContext()) {
            context.createProducer().send(queue, "one");
        }
        assertNull(next());

        transactions.commit();

        assertEquals("one", next());
    }

    @Test
    void aRollbackUndoesSendsAndGivesReceivesBack() throws Exception {
        reader.createProducer().send(queue, "kept");
        transactions.begin();
        try (JMSContext context = factory.createContext(); var consumer = context.createConsumer(queue)) {
            assertEquals("kept", consumer.receiveBody(String.class, 2_000));
            context.createProducer().send(queue, "dropped");
        }

        transactions.rollback();

        assertEquals("kept", next());
        assertNull(next());
    }

    @Test
    void theSessionParametersAreIgnoredAndTheOutcomeIsNotTheApplications() throws Exception {
        transactions.begin();
        try (JMSContext context = factory.createContext(JMSContext.CLIENT_ACKNOWLEDGE)) {
            assertEquals(JMSContext.SESSION_TRANSACTED, context.getSessionMode());
            assertThrows(TransactionInProgressRuntimeException.class, context::commit);
            assertThrows(TransactionInProgressRuntimeException.class, context::rollback);
            assertThrows(TransactionInProgressRuntimeException.class, context::recover);
            assertThrows(TransactionInProgressRuntimeException.class, context::acknowledge);
        }
    }

    @Test
    void aClosedContextRefusesFurtherUse() throws Exception {
        transactions.begin();
        JMSContext context = factory.createContext();
        context.close();

        assertThrows(IllegalStateRuntimeException.class, context::createProducer);
    }

    @Test
    void aSessionAndItsConnectionClosedBeforeTheCommitSendAtTheCommit() throws Exception {
        transactions.begin();
        try (Connection connection = factory.createConnection();
                Session session = connection.createSession(false, Session.CLIENT_ACKNOWLEDGE)) {
            assertThrows(TransactionInProgressException.class, session::commit);
            session.createProducer(queue).send(session.createTextMessage("two"));
        }
        assertNull(next());

        transactions.commit();

        assertEquals("two", next());
    }

    @Test
    void outsideATransactionTransactedAndClientAcknowledgeAreAutoAcknowledge() throws Exception {
        try (JMSContext context = factory.createContext(JMSContext.SESSION_TRANSACTED);
                Connection connection = factory.createConnection();
                Session session = connection.createSession(Session.CLIENT_ACKNOWLEDGE)) {
            assertEquals(JMSContext.AUTO_ACKNOWLEDGE, context.getSessionMode());
            assertEquals(Session.AUTO_ACKNOWLEDGE, session.getAcknowledgeMode());
            context.createProducer().send(queue, "now");
            assertEquals("now", next());
        }
    }

    @Test
    void aTransactionMarkedForRollbackTakesNoContext() throws Exception {
        transactions.begin();
        transactions.setRollbackOnly();

        JMSRuntimeException failure = assertThrows(JMSRuntimeException.class, factory::createContext);

        assertEquals(RollbackException.class, failure.getCause().getClass());
    }

    @Test
    void aBrokerOfTheNetworkIsRefusedInATransaction() throws Exception {
        ConnectionFactory network = TassisJta.over(TassisConnectionFactory.fromUrl("tassis:amqp://localhost:1"), transactions);
        transactions.begin();

        assertThrows(JMSRuntimeException.class, network::createContext);
    }

    @Test
    void afterTheCompletionThereIsNoTransactionToTakePartIn() throws Exception {
        AtomicReference<Integer> mode = new AtomicReference<>();
        transactions.begin();
        transactions.getTransaction().registerSynchronization(new Synchronization() {
            @Override
            public void beforeCompletion() {
                // Nothing to do.
            }

            @Override
            public void afterCompletion(int status) {
                try (JMSContext context = factory.createContext()) {
                    mode.set(context.getSessionMode());
                }
            }
        });

        transactions.commit();

        assertEquals(JMSContext.AUTO_ACKNOWLEDGE, mode.get());
    }

    /** A transaction that is marked for rollback by the time Tassis registers its second synchronization. */
    @Test
    void aContextThatCannotBeRegisteredIsClosedAndForgotten() throws Exception {
        AtomicInteger registrations = new AtomicInteger();
        AtomicInteger closed = new AtomicInteger();
        ConnectionFactory counting = counting(closed);
        transactions.begin();
        Transaction real = transactions.getTransaction();
        Transaction refusing = proxy(Transaction.class, real, (method, arguments) -> {
            if (method.getName().equals("registerSynchronization") && registrations.incrementAndGet() == 2) {
                throw new RollbackException("marked for rollback");
            }
            return method.invoke(real, arguments);
        });
        TransactionManager manager = proxy(TransactionManager.class, transactions,
                (method, arguments) -> method.getName().equals("getTransaction") ? refusing
                        : method.invoke(transactions, arguments));
        TransactionScopedContexts scoped = new TransactionScopedContexts(manager);

        assertThrows(JMSRuntimeException.class, () -> scoped.current("key", () -> counting, null, null));
        JMSContext second = scoped.current("key", () -> counting, null, null);

        assertEquals(JMSContext.SESSION_TRANSACTED, second.getSessionMode());
        transactions.rollback();
        assertThrows(IllegalStateRuntimeException.class, second::createProducer);
        assertEquals(2, closed.get(), "the context that was refused is closed too");
    }

    /** The factory of the test, counting the XA contexts that are closed. */
    private ConnectionFactory counting(AtomicInteger closed) {
        return (ConnectionFactory) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] {ConnectionFactory.class, XAConnectionFactory.class}, (proxy, method, arguments) -> {
                    XAJMSContext real = plain.createXAContext();
                    return proxy(XAJMSContext.class, real, (called, passed) -> {
                        if (called.getName().equals("close")) {
                            closed.incrementAndGet();
                        }
                        return called.invoke(real, passed);
                    });
                });
    }

    private interface Call {
        Object apply(Method method, Object[] arguments) throws Throwable;
    }

    private static <T> T proxy(Class<T> type, T target, Call call) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type},
                (proxy, method, arguments) -> method.getDeclaringClass() == Object.class
                        ? method.invoke(target, arguments) : call.apply(method, arguments)));
    }

    @Test
    void aCloseThatIsRefusedIsReportedAndCanBeAskedAgain() throws Exception {
        Connection connection = factory.createConnection();
        connection.start();
        transactions.begin();
        Session session = connection.createSession();
        transactions.commit();
        CompletableFuture<Exception> refusal = new CompletableFuture<>();
        session.createConsumer(queue).setMessageListener(message -> {
            try {
                session.close();
                refusal.complete(null);
            } catch (Exception e) {
                refusal.complete(e);
            }
        });
        reader.createProducer().send(queue, "close me");

        assertEquals(jakarta.jms.IllegalStateException.class, refusal.get(5, TimeUnit.SECONDS).getClass());

        session.close();
        connection.close();
    }
}
