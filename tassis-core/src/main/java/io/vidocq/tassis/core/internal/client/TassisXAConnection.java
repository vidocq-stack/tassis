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
package io.vidocq.tassis.core.internal.client;

import io.vidocq.tassis.core.internal.broker.BrokerConnection;
import jakarta.jms.JMSException;
import jakarta.jms.XAQueueConnection;
import jakarta.jms.XAQueueSession;
import jakarta.jms.XASession;
import jakarta.jms.XATopicConnection;
import jakarta.jms.XATopicSession;

/**
 * A connection that also opens the sessions of distributed transactions (Jakarta Messaging 3.1
 * chapter 11). Its other sessions are those of any connection.
 */
public final class TassisXAConnection extends TassisConnection implements XAQueueConnection, XATopicConnection {

    public TassisXAConnection(BrokerConnection link, Domain domain, String configuredClientId,
            int maxListenerDeliveries) throws JMSException {
        super(link, domain, configuredClientId, maxListenerDeliveries);
    }

    @Override
    public XASession createXASession() throws JMSException {
        return openXASession(domain());
    }

    @Override
    public XAQueueSession createXAQueueSession() throws JMSException {
        return openXASession(Domain.QUEUE);
    }

    @Override
    public XATopicSession createXATopicSession() throws JMSException {
        return openXASession(Domain.TOPIC);
    }
}
