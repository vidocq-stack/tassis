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

import jakarta.jms.BytesMessage;
import jakarta.jms.Destination;
import jakarta.jms.IllegalStateException;
import jakarta.jms.JMSException;
import jakarta.jms.MapMessage;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageListener;
import jakarta.jms.MessageProducer;
import jakarta.jms.ObjectMessage;
import jakarta.jms.Queue;
import jakarta.jms.QueueBrowser;
import jakarta.jms.Session;
import jakarta.jms.StreamMessage;
import jakarta.jms.TemporaryQueue;
import jakarta.jms.TemporaryTopic;
import jakarta.jms.TextMessage;
import jakarta.jms.Topic;
import jakarta.jms.TopicSubscriber;
import jakarta.jms.TransactionInProgressException;
import jakarta.jms.XASession;
import java.io.Serializable;

/** The session of a transaction in progress: its outcome is the transaction manager's. */
final class JtaSession implements Session {

    private final XASession distributed;
    private final Session session;
    private final DeferredClose connection;
    private final DeferredClose closing;

    JtaSession(XASession distributed, DeferredClose connection) throws JMSException {
        this.distributed = distributed;
        this.session = distributed.getSession();
        this.connection = connection;
        this.closing = new DeferredClose(this::closeNow);
    }

    void enlist(Enlistment enlistment) throws JMSException {
        closing.hold();
        connection.hold();
        try {
            enlistment.enlist(distributed.getXAResource(), this::completed);
        } catch (JMSException | RuntimeException e) {
            connection.release();
            throw e;
        }
    }

    private void completed() {
        closing.release();
        connection.release();
    }

    private void closeNow() {
        try {
            distributed.close();
        } catch (JMSException e) {
            throw new CloseFailure(e);
        }
    }

    private Session open() throws JMSException {
        if (closing.asked()) {
            throw new IllegalStateException("the session is closed");
        }
        return session;
    }

    private static TransactionInProgressException refused(String method) {
        return new TransactionInProgressException(method + "() on a session that takes part in a transaction");
    }

    @Override
    public void close() throws JMSException {
        try {
            closing.ask();
        } catch (CloseFailure e) {
            throw e.reason;
        }
    }

    /** Carries the refusal of the session through {@link DeferredClose}. */
    private static final class CloseFailure extends RuntimeException {

        private static final long serialVersionUID = 1L;

        private final transient JMSException reason;

        private CloseFailure(JMSException reason) {
            super(reason);
            this.reason = reason;
        }
    }

    @Override
    public void commit() throws JMSException {
        throw refused("commit");
    }

    @Override
    public void rollback() throws JMSException {
        throw refused("rollback");
    }

    @Override
    public void recover() throws JMSException {
        throw refused("recover");
    }

    @Override
    public void run() {
        throw new UnsupportedOperationException("run() is for application servers, not in a transaction");
    }

    @Override
    public BytesMessage createBytesMessage() throws JMSException {
        return open().createBytesMessage();
    }

    @Override
    public MapMessage createMapMessage() throws JMSException {
        return open().createMapMessage();
    }

    @Override
    public Message createMessage() throws JMSException {
        return open().createMessage();
    }

    @Override
    public ObjectMessage createObjectMessage() throws JMSException {
        return open().createObjectMessage();
    }

    @Override
    public ObjectMessage createObjectMessage(Serializable object) throws JMSException {
        return open().createObjectMessage(object);
    }

    @Override
    public StreamMessage createStreamMessage() throws JMSException {
        return open().createStreamMessage();
    }

    @Override
    public TextMessage createTextMessage() throws JMSException {
        return open().createTextMessage();
    }

    @Override
    public TextMessage createTextMessage(String text) throws JMSException {
        return open().createTextMessage(text);
    }

    @Override
    public boolean getTransacted() throws JMSException {
        return open().getTransacted();
    }

    @Override
    public int getAcknowledgeMode() throws JMSException {
        return open().getAcknowledgeMode();
    }

    @Override
    public MessageListener getMessageListener() throws JMSException {
        return open().getMessageListener();
    }

    @Override
    public void setMessageListener(MessageListener listener) throws JMSException {
        open().setMessageListener(listener);
    }

    @Override
    public MessageProducer createProducer(Destination destination) throws JMSException {
        return open().createProducer(destination);
    }

    @Override
    public MessageConsumer createConsumer(Destination destination) throws JMSException {
        return open().createConsumer(destination);
    }

    @Override
    public MessageConsumer createConsumer(Destination destination, String messageSelector) throws JMSException {
        return open().createConsumer(destination, messageSelector);
    }

    @Override
    public MessageConsumer createConsumer(Destination destination, String messageSelector, boolean noLocal) throws JMSException {
        return open().createConsumer(destination, messageSelector, noLocal);
    }

    @Override
    public MessageConsumer createSharedConsumer(Topic topic, String sharedSubscriptionName) throws JMSException {
        return open().createSharedConsumer(topic, sharedSubscriptionName);
    }

    @Override
    public MessageConsumer createSharedConsumer(Topic topic, String sharedSubscriptionName, String messageSelector) throws JMSException {
        return open().createSharedConsumer(topic, sharedSubscriptionName, messageSelector);
    }

    @Override
    public Queue createQueue(String queueName) throws JMSException {
        return open().createQueue(queueName);
    }

    @Override
    public Topic createTopic(String topicName) throws JMSException {
        return open().createTopic(topicName);
    }

    @Override
    public TopicSubscriber createDurableSubscriber(Topic topic, String name) throws JMSException {
        return open().createDurableSubscriber(topic, name);
    }

    @Override
    public TopicSubscriber createDurableSubscriber(Topic topic, String name, String messageSelector, boolean noLocal) throws JMSException {
        return open().createDurableSubscriber(topic, name, messageSelector, noLocal);
    }

    @Override
    public MessageConsumer createDurableConsumer(Topic topic, String name) throws JMSException {
        return open().createDurableConsumer(topic, name);
    }

    @Override
    public MessageConsumer createDurableConsumer(Topic topic, String name, String messageSelector, boolean noLocal) throws JMSException {
        return open().createDurableConsumer(topic, name, messageSelector, noLocal);
    }

    @Override
    public MessageConsumer createSharedDurableConsumer(Topic topic, String name) throws JMSException {
        return open().createSharedDurableConsumer(topic, name);
    }

    @Override
    public MessageConsumer createSharedDurableConsumer(Topic topic, String name, String messageSelector) throws JMSException {
        return open().createSharedDurableConsumer(topic, name, messageSelector);
    }

    @Override
    public QueueBrowser createBrowser(Queue queue) throws JMSException {
        return open().createBrowser(queue);
    }

    @Override
    public QueueBrowser createBrowser(Queue queue, String messageSelector) throws JMSException {
        return open().createBrowser(queue, messageSelector);
    }

    @Override
    public TemporaryQueue createTemporaryQueue() throws JMSException {
        return open().createTemporaryQueue();
    }

    @Override
    public TemporaryTopic createTemporaryTopic() throws JMSException {
        return open().createTemporaryTopic();
    }

    @Override
    public void unsubscribe(String name) throws JMSException {
        open().unsubscribe(name);
    }
}
