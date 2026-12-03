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

import jakarta.jms.ConnectionFactory;
import jakarta.jms.JMSContext;
import jakarta.jms.JMSException;
import jakarta.jms.JMSRuntimeException;
import jakarta.jms.XAConnectionFactory;
import jakarta.transaction.RollbackException;
import jakarta.transaction.Synchronization;
import jakarta.transaction.SystemException;
import jakarta.transaction.Transaction;
import jakarta.transaction.TransactionManager;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/**
 * One context per transaction and key, closed when the transaction completes (§12.4.4). Public
 * for the CDI bean of this module; applications use {@link TassisJtaCdi}.
 */
public final class TransactionScopedContexts {

    private final TransactionManager transactions;
    private final Enlistment enlistment;

    /** By transaction: its completion may come from another thread. */
    private final Map<Transaction, Map<Object, JMSContext>> contexts = new ConcurrentHashMap<>();

    public TransactionScopedContexts(TransactionManager transactions) {
        this.transactions = transactions;
        this.enlistment = new Enlistment(transactions);
    }

    /** The context of the transaction in progress, or {@code null} if there is none. */
    public JMSContext current(Object key, Supplier<ConnectionFactory> factory, String userName, String password) {
        try {
            if (!enlistment.inTransaction()) {
                return null;
            }
            Transaction transaction = transactions.getTransaction();
            Map<Object, JMSContext> ofTransaction = contexts.get(transaction);
            JMSContext context = ofTransaction == null ? null : ofTransaction.get(key);
            if (context == null) {
                context = create(factory.get(), userName, password);
                register(transaction, key, context);
            }
            return context;
        } catch (JMSException | SystemException | RollbackException e) {
            JMSRuntimeException failure = new JMSRuntimeException(e.getMessage());
            failure.initCause(e);
            throw failure;
        }
    }

    private JMSContext create(ConnectionFactory factory, String userName, String password) throws JMSException {
        if (!(factory instanceof XAConnectionFactory distributed)) {
            throw new JMSRuntimeException("the connection factory " + factory.getClass().getName()
                    + " cannot take part in a transaction: it is not an XAConnectionFactory");
        }
        return JtaContext.enlisted(distributed, userName, password, enlistment);
    }

    private void register(Transaction transaction, Object key, JMSContext context)
            throws SystemException, RollbackException {
        // Kept first: the transaction may complete as soon as the synchronization is registered.
        contexts.computeIfAbsent(transaction, started -> new ConcurrentHashMap<>()).put(key, context);
        try {
            transaction.registerSynchronization(new Synchronization() {
                @Override
                public void beforeCompletion() {
                    // Nothing to flush: the sends wait in the branch.
                }

                @Override
                public void afterCompletion(int status) {
                    contexts.remove(transaction);
                    context.close();
                }
            });
        } catch (SystemException | RollbackException | RuntimeException e) {
            forget(transaction, key);
            // Closes once the transaction it is enlisted in has completed.
            context.close();
            throw e;
        }
    }

    private void forget(Transaction transaction, Object key) {
        contexts.computeIfPresent(transaction, (started, ofTransaction) -> {
            ofTransaction.remove(key);
            return ofTransaction.isEmpty() ? null : ofTransaction;
        });
    }
}
