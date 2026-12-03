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

import jakarta.jms.JMSException;
import jakarta.transaction.RollbackException;
import jakarta.transaction.Status;
import jakarta.transaction.Synchronization;
import jakarta.transaction.SystemException;
import jakarta.transaction.Transaction;
import jakarta.transaction.TransactionManager;
import javax.transaction.xa.XAResource;

/** What Tassis asks of the transaction manager. */
final class Enlistment {

    private final TransactionManager transactions;

    Enlistment(TransactionManager transactions) {
        this.transactions = transactions;
    }

    /**
     * Whether there is a transaction to take part in: one that has completed, which the thread
     * may still carry while the synchronizations are told, is not one.
     */
    boolean inTransaction() throws JMSException {
        try {
            int status = transactions.getStatus();
            return status != Status.STATUS_NO_TRANSACTION && status != Status.STATUS_COMMITTED
                    && status != Status.STATUS_ROLLEDBACK && status != Status.STATUS_UNKNOWN;
        } catch (SystemException e) {
            throw failure("the status of the transaction could not be read", e);
        }
    }

    /** Enlists the resource in the transaction in progress, and runs {@code completed} after it. */
    void enlist(XAResource resource, Runnable completed) throws JMSException {
        try {
            Transaction transaction = transactions.getTransaction();
            transaction.enlistResource(resource);
            transaction.registerSynchronization(new Synchronization() {
                @Override
                public void beforeCompletion() {
                    // The transaction manager ends the work of the branch itself.
                }

                @Override
                public void afterCompletion(int status) {
                    completed.run();
                }
            });
        } catch (RollbackException | SystemException | IllegalStateException e) {
            throw failure("the session could not take part in the transaction", e);
        }
    }

    private static JMSException failure(String reason, Exception cause) {
        JMSException failure = new JMSException(reason + ": " + cause.getMessage());
        failure.setLinkedException(cause);
        failure.initCause(cause);
        return failure;
    }
}
