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

import jakarta.jms.Connection;
import jakarta.jms.ConnectionFactory;
import jakarta.jms.JMSContext;
import jakarta.jms.JMSException;
import jakarta.jms.JMSRuntimeException;
import jakarta.jms.XAConnectionFactory;

final class JtaConnectionFactory implements ConnectionFactory {

    private final ConnectionFactory ordinary;
    private final XAConnectionFactory distributed;
    private final Enlistment enlistment;

    JtaConnectionFactory(ConnectionFactory ordinary, XAConnectionFactory distributed, Enlistment enlistment) {
        this.ordinary = ordinary;
        this.distributed = distributed;
        this.enlistment = enlistment;
    }

    @Override
    public Connection createConnection() throws JMSException {
        return new JtaConnection(distributed.createXAConnection(), enlistment);
    }

    @Override
    public Connection createConnection(String userName, String password) throws JMSException {
        return new JtaConnection(distributed.createXAConnection(userName, password), enlistment);
    }

    @Override
    public JMSContext createContext() {
        return createContext(null, null, JMSContext.AUTO_ACKNOWLEDGE);
    }

    @Override
    public JMSContext createContext(String userName, String password) {
        return createContext(userName, password, JMSContext.AUTO_ACKNOWLEDGE);
    }

    @Override
    public JMSContext createContext(int sessionMode) {
        return createContext(null, null, sessionMode);
    }

    @Override
    public JMSContext createContext(String userName, String password, int sessionMode) {
        try {
            if (!enlistment.inTransaction()) {
                int mode = outsideATransaction(sessionMode);
                return userName == null ? ordinary.createContext(mode)
                        : ordinary.createContext(userName, password, mode);
            }
            return JtaContext.enlisted(distributed, userName, password, enlistment);
        } catch (JMSException e) {
            JMSRuntimeException failure = new JMSRuntimeException(e.getMessage(), e.getErrorCode());
            failure.initCause(e.getCause() == null ? e : e.getCause());
            throw failure;
        }
    }

    /** §12.3: no local transaction and no client acknowledgement. */
    static int outsideATransaction(int sessionMode) {
        return sessionMode == JMSContext.DUPS_OK_ACKNOWLEDGE ? sessionMode : JMSContext.AUTO_ACKNOWLEDGE;
    }
}
