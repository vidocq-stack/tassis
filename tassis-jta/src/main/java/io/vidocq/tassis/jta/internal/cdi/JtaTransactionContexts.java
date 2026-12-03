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
package io.vidocq.tassis.jta.internal.cdi;

import io.vidocq.tassis.cdi.spi.TransactionContexts;
import io.vidocq.tassis.jta.TransactionScopedContexts;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.jms.ConnectionFactory;
import jakarta.jms.JMSContext;
import jakarta.transaction.TransactionManager;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

@ApplicationScoped
public class JtaTransactionContexts implements TransactionContexts {

    private TransactionManager transactionManager;

    private final AtomicReference<TransactionScopedContexts> contexts = new AtomicReference<>();

    @Inject
    void setTransactionManager(TransactionManager transactionManager) {
        this.transactionManager = transactionManager;
    }

    @Override
    public JMSContext current(Object key, Supplier<ConnectionFactory> factory, String userName, String password) {
        return contexts().current(key, factory, userName, password);
    }

    /** One for the application: it holds the contexts of the transactions in progress. */
    private TransactionScopedContexts contexts() {
        TransactionScopedContexts current = contexts.get();
        if (current != null) {
            return current;
        }
        // Creating one does nothing but allocate: a thread that loses the race drops its own.
        contexts.compareAndSet(null, new TransactionScopedContexts(transactionManager));
        return contexts.get();
    }
}
