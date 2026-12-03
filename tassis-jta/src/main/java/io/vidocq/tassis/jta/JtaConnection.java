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
import jakarta.jms.ConnectionConsumer;
import jakarta.jms.ConnectionMetaData;
import jakarta.jms.Destination;
import jakarta.jms.ExceptionListener;
import jakarta.jms.IllegalStateException;
import jakarta.jms.JMSException;
import jakarta.jms.ServerSessionPool;
import jakarta.jms.Session;
import jakarta.jms.Topic;
import jakarta.jms.XAConnection;
import jakarta.jms.XASession;
import java.util.concurrent.atomic.AtomicReference;

/** A connection whose sessions take part in the transaction they are created in. */
final class JtaConnection implements Connection {

    private final XAConnection connection;
    private final Enlistment enlistment;
    private final DeferredClose closing;
    private final AtomicReference<JMSException> closeFailure = new AtomicReference<>();

    JtaConnection(XAConnection connection, Enlistment enlistment) {
        this.connection = connection;
        this.enlistment = enlistment;
        this.closing = new DeferredClose(this::closeNow);
    }

    private void closeNow() {
        try {
            connection.close();
        } catch (JMSException e) {
            closeFailure.set(e);
            System.getLogger(JtaConnection.class.getName())
                    .log(System.Logger.Level.WARNING, "a connection failed to close", e);
        }
    }

    private XAConnection open() throws JMSException {
        if (closing.asked()) {
            throw new IllegalStateException("the connection is closed");
        }
        return connection;
    }

    @Override
    public void close() throws JMSException {
        closing.ask();
        JMSException failure = closeFailure.get();
        if (failure != null) {
            throw failure;
        }
    }

    @Override
    public Session createSession() throws JMSException {
        return createSession(Session.AUTO_ACKNOWLEDGE);
    }

    @Override
    public Session createSession(boolean transacted, int acknowledgeMode) throws JMSException {
        return createSession(transacted ? Session.SESSION_TRANSACTED : acknowledgeMode);
    }

    @Override
    @SuppressWarnings("java:S2095") // the caller owns the session; DeferredClose closes it after the transaction
    public Session createSession(int sessionMode) throws JMSException {
        if (!enlistment.inTransaction()) {
            return open().createSession(JtaConnectionFactory.outsideATransaction(sessionMode));
        }
        XASession session = open().createXASession();
        JtaSession enlisted = new JtaSession(session, closing);
        try {
            enlisted.enlist(enlistment);
        } catch (JMSException | RuntimeException e) {
            session.close();
            throw e;
        }
        return enlisted;
    }

    @Override
    public String getClientID() throws JMSException {
        return open().getClientID();
    }

    @Override
    public void setClientID(String clientID) throws JMSException {
        open().setClientID(clientID);
    }

    @Override
    public ConnectionMetaData getMetaData() throws JMSException {
        return open().getMetaData();
    }

    @Override
    public ExceptionListener getExceptionListener() throws JMSException {
        return open().getExceptionListener();
    }

    @Override
    public void setExceptionListener(ExceptionListener listener) throws JMSException {
        open().setExceptionListener(listener);
    }

    @Override
    public void start() throws JMSException {
        open().start();
    }

    @Override
    public void stop() throws JMSException {
        open().stop();
    }

    @Override
    public ConnectionConsumer createConnectionConsumer(Destination destination, String messageSelector, ServerSessionPool sessionPool, int maxMessages) throws JMSException {
        return open().createConnectionConsumer(destination, messageSelector, sessionPool, maxMessages);
    }

    @Override
    public ConnectionConsumer createSharedConnectionConsumer(Topic topic, String subscriptionName, String messageSelector, ServerSessionPool sessionPool, int maxMessages) throws JMSException {
        return open().createSharedConnectionConsumer(topic, subscriptionName, messageSelector, sessionPool, maxMessages);
    }

    @Override
    public ConnectionConsumer createDurableConnectionConsumer(Topic topic, String subscriptionName, String messageSelector, ServerSessionPool sessionPool, int maxMessages) throws JMSException {
        return open().createDurableConnectionConsumer(topic, subscriptionName, messageSelector, sessionPool, maxMessages);
    }

    @Override
    public ConnectionConsumer createSharedDurableConnectionConsumer(Topic topic, String subscriptionName, String messageSelector, ServerSessionPool sessionPool, int maxMessages) throws JMSException {
        return open().createSharedDurableConnectionConsumer(topic, subscriptionName, messageSelector, sessionPool, maxMessages);
    }
}
