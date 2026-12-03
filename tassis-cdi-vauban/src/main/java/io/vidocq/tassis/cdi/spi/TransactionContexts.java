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
package io.vidocq.tassis.cdi.spi;

import jakarta.jms.ConnectionFactory;
import jakarta.jms.JMSContext;
import java.util.function.Supplier;

/**
 * What an injected context is inside a Jakarta Transaction (§12.4.4). Implemented by
 * {@code tassis-jta}: without it, an injected context knows the request only.
 */
public interface TransactionContexts {

    /**
     * The context of the transaction in progress, created on first use and closed when the
     * transaction completes, or {@code null} if there is no transaction.
     *
     * @param key      what distinguishes two contexts of one transaction
     * @param factory  the connection factory, asked for when the context is created
     * @param userName the user, or {@code null} for none
     * @param password the password of that user
     */
    JMSContext current(Object key, Supplier<ConnectionFactory> factory, String userName, String password);
}
