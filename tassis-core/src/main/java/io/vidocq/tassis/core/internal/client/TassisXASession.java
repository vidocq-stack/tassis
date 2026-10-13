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

import jakarta.jms.JMSException;
import jakarta.jms.QueueSession;
import jakarta.jms.Session;
import jakarta.jms.TopicSession;
import jakarta.jms.XAQueueSession;
import jakarta.jms.XATopicSession;
import javax.transaction.xa.XAResource;

/**
 * The session of a distributed transaction (Jakarta Messaging 3.1 chapter 11): a session whose
 * transactions are the branches its {@link TassisXAResource} is told to work for. What that
 * changes in a session is in {@link TassisSession}.
 */
public final class TassisXASession extends TassisSession implements XAQueueSession, XATopicSession {

    private final TassisXAResource resource = new TassisXAResource(this);

    TassisXASession(TassisConnection connection, Domain domain) {
        super(connection, SESSION_TRANSACTED, domain, true);
    }

    @Override
    public XAResource getXAResource() {
        return resource;
    }

    @Override
    public Session getSession() throws JMSException {
        checkOpen();
        return this;
    }

    @Override
    public QueueSession getQueueSession() throws JMSException {
        return (QueueSession) getSession();
    }

    @Override
    public TopicSession getTopicSession() throws JMSException {
        return (TopicSession) getSession();
    }

    @Override
    void abandonBranches() {
        resource.sessionClosed();
    }
}
