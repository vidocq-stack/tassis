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
import jakarta.jms.XAConnectionFactory;
import jakarta.transaction.TransactionManager;
import java.util.Objects;

/**
 * Entry point: connection factories whose sessions and contexts take part in the Jakarta
 * Transaction in progress when they are created.
 */
public final class TassisJta {

    private TassisJta() {
    }

    /**
     * A factory that enlists in {@code transactions} what is created inside a transaction.
     *
     * @param factory      a factory that is also an XA factory, as a broker of this JVM is
     * @param transactions the transaction manager of the application
     */
    public static <F extends ConnectionFactory & XAConnectionFactory> ConnectionFactory over(
            F factory, TransactionManager transactions) {
        Objects.requireNonNull(factory, "factory");
        Objects.requireNonNull(transactions, "transactions");
        return new JtaConnectionFactory(factory, factory, new Enlistment(transactions));
    }
}
