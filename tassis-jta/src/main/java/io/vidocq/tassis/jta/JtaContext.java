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
import jakarta.jms.ConnectionMetaData;
import jakarta.jms.Destination;
import jakarta.jms.ExceptionListener;
import jakarta.jms.IllegalStateRuntimeException;
import jakarta.jms.JMSConsumer;
import jakarta.jms.JMSContext;
import jakarta.jms.JMSException;
import jakarta.jms.JMSProducer;
import jakarta.jms.JMSRuntimeException;
import jakarta.jms.MapMessage;
import jakarta.jms.Message;
import jakarta.jms.ObjectMessage;
import jakarta.jms.Queue;
import jakarta.jms.QueueBrowser;
import jakarta.jms.StreamMessage;
import jakarta.jms.TemporaryQueue;
import jakarta.jms.TemporaryTopic;
import jakarta.jms.TextMessage;
import jakarta.jms.Topic;
import jakarta.jms.TransactionInProgressRuntimeException;
import jakarta.jms.XAConnectionFactory;
import jakarta.jms.XAJMSContext;
import java.io.Serializable;

/** The context of a transaction in progress: its outcome is the transaction manager's. */
final class JtaContext implements JMSContext {

    private final XAJMSContext distributed;
    private final JMSContext context;
    private final DeferredClose closing;

    JtaContext(XAJMSContext distributed) {
        this.distributed = distributed;
        this.context = distributed.getContext();
        this.closing = new DeferredClose(distributed::close);
    }

    /** A new context, enlisted in the transaction in progress. */
    @SuppressWarnings("java:S2095") // the caller owns the context; DeferredClose closes it after the transaction
    static JtaContext enlisted(XAConnectionFactory factory, String userName, String password, Enlistment enlistment)
            throws JMSException {
        XAJMSContext context = userName == null ? factory.createXAContext()
                : factory.createXAContext(userName, password);
        JtaContext enlisted = new JtaContext(context);
        try {
            enlisted.enlist(enlistment);
        } catch (JMSException | RuntimeException e) {
            context.close();
            throw e;
        }
        return enlisted;
    }

    private void enlist(Enlistment enlistment) throws JMSException {
        closing.hold();
        enlistment.enlist(distributed.getXAResource(), closing::release);
    }

    private JMSContext open() {
        if (closing.asked()) {
            throw new IllegalStateRuntimeException("the context is closed");
        }
        return context;
    }

    private static TransactionInProgressRuntimeException refused(String method) {
        return new TransactionInProgressRuntimeException(method + "() on a context that takes part in a transaction");
    }

    @Override
    public void close() {
        closing.ask();
    }

    @Override
    public void commit() {
        throw refused("commit");
    }

    @Override
    public void rollback() {
        throw refused("rollback");
    }

    @Override
    public void recover() {
        throw refused("recover");
    }

    @Override
    public void acknowledge() {
        throw refused("acknowledge");
    }

    @Override
    public JMSContext createContext(int sessionMode) {
        throw new JMSRuntimeException("one session per connection in a transaction (§12.2): "
                + "ask the factory for another context");
    }

    @Override
    public JMSProducer createProducer() {
        return open().createProducer();
    }

    @Override
    public String getClientID() {
        return open().getClientID();
    }

    @Override
    public void setClientID(String clientID) {
        open().setClientID(clientID);
    }

    @Override
    public ConnectionMetaData getMetaData() {
        return open().getMetaData();
    }

    @Override
    public ExceptionListener getExceptionListener() {
        return open().getExceptionListener();
    }

    @Override
    public void setExceptionListener(ExceptionListener listener) {
        open().setExceptionListener(listener);
    }

    @Override
    public void start() {
        open().start();
    }

    @Override
    public void stop() {
        open().stop();
    }

    @Override
    public void setAutoStart(boolean autoStart) {
        open().setAutoStart(autoStart);
    }

    @Override
    public boolean getAutoStart() {
        return open().getAutoStart();
    }

    @Override
    public BytesMessage createBytesMessage() {
        return open().createBytesMessage();
    }

    @Override
    public MapMessage createMapMessage() {
        return open().createMapMessage();
    }

    @Override
    public Message createMessage() {
        return open().createMessage();
    }

    @Override
    public ObjectMessage createObjectMessage() {
        return open().createObjectMessage();
    }

    @Override
    public ObjectMessage createObjectMessage(Serializable object) {
        return open().createObjectMessage(object);
    }

    @Override
    public StreamMessage createStreamMessage() {
        return open().createStreamMessage();
    }

    @Override
    public TextMessage createTextMessage() {
        return open().createTextMessage();
    }

    @Override
    public TextMessage createTextMessage(String text) {
        return open().createTextMessage(text);
    }

    @Override
    public boolean getTransacted() {
        return open().getTransacted();
    }

    @Override
    public int getSessionMode() {
        return open().getSessionMode();
    }

    @Override
    public JMSConsumer createConsumer(Destination destination) {
        return open().createConsumer(destination);
    }

    @Override
    public JMSConsumer createConsumer(Destination destination, String messageSelector) {
        return open().createConsumer(destination, messageSelector);
    }

    @Override
    public JMSConsumer createConsumer(Destination destination, String messageSelector, boolean noLocal) {
        return open().createConsumer(destination, messageSelector, noLocal);
    }

    @Override
    public Queue createQueue(String queueName) {
        return open().createQueue(queueName);
    }

    @Override
    public Topic createTopic(String topicName) {
        return open().createTopic(topicName);
    }

    @Override
    public JMSConsumer createDurableConsumer(Topic topic, String name) {
        return open().createDurableConsumer(topic, name);
    }

    @Override
    public JMSConsumer createDurableConsumer(Topic topic, String name, String messageSelector, boolean noLocal) {
        return open().createDurableConsumer(topic, name, messageSelector, noLocal);
    }

    @Override
    public JMSConsumer createSharedDurableConsumer(Topic topic, String name) {
        return open().createSharedDurableConsumer(topic, name);
    }

    @Override
    public JMSConsumer createSharedDurableConsumer(Topic topic, String name, String messageSelector) {
        return open().createSharedDurableConsumer(topic, name, messageSelector);
    }

    @Override
    public JMSConsumer createSharedConsumer(Topic topic, String sharedSubscriptionName) {
        return open().createSharedConsumer(topic, sharedSubscriptionName);
    }

    @Override
    public JMSConsumer createSharedConsumer(Topic topic, String sharedSubscriptionName, String messageSelector) {
        return open().createSharedConsumer(topic, sharedSubscriptionName, messageSelector);
    }

    @Override
    public QueueBrowser createBrowser(Queue queue) {
        return open().createBrowser(queue);
    }

    @Override
    public QueueBrowser createBrowser(Queue queue, String messageSelector) {
        return open().createBrowser(queue, messageSelector);
    }

    @Override
    public TemporaryQueue createTemporaryQueue() {
        return open().createTemporaryQueue();
    }

    @Override
    public TemporaryTopic createTemporaryTopic() {
        return open().createTemporaryTopic();
    }

    @Override
    public void unsubscribe(String name) {
        open().unsubscribe(name);
    }
}
