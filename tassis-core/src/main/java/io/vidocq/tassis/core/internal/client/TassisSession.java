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

import io.vidocq.tassis.core.TassisQueue;
import io.vidocq.tassis.core.TassisTopic;
import io.vidocq.tassis.core.internal.broker.BrokerConnection;
import io.vidocq.tassis.core.internal.broker.CommitOutcomeUnknownException;
import io.vidocq.tassis.core.internal.message.TassisBytesMessage;
import io.vidocq.tassis.core.internal.message.TassisMapMessage;
import io.vidocq.tassis.core.internal.message.TassisMessage;
import io.vidocq.tassis.core.internal.message.TassisObjectMessage;
import io.vidocq.tassis.core.internal.message.TassisStreamMessage;
import io.vidocq.tassis.core.internal.message.TassisTextMessage;
import io.vidocq.tassis.core.internal.selector.Selector;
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
import jakarta.jms.QueueReceiver;
import jakarta.jms.QueueSender;
import jakarta.jms.QueueSession;
import jakarta.jms.StreamMessage;
import jakarta.jms.TemporaryQueue;
import jakarta.jms.TemporaryTopic;
import jakarta.jms.TextMessage;
import jakarta.jms.Topic;
import jakarta.jms.TopicPublisher;
import jakarta.jms.TopicSession;
import jakarta.jms.TopicSubscriber;
import jakarta.jms.TransactionInProgressException;
import jakarta.jms.TransactionRolledBackException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * A single-threaded context for producing and consuming messages (Jakarta
 * Messaging 3.1 §6.2).
 *
 * <p>The session answers for every message its consumers took and that is not settled yet: the
 * messages of the current transaction, or the unacknowledged ones of a client-acknowledged
 * session. It tells the broker to settle them (commit, acknowledge) or gives them back
 * (rollback, recover, close). The broker keeps them meanwhile, and gives them back itself if
 * the connection ends first. For a receive of an automatically acknowledged session the broker
 * settles on delivery, and the session answers for nothing.
 *
 * <p>The session of a distributed transaction ({@link TassisXASession}, chapter 11) is a
 * transacted session whose transaction is a branch a transaction manager chose for it, and
 * which changes: the two lists below are then the work done for the branch the session is
 * associated with. Associated with none, it sends at once and acknowledges what it receives.
 */
public sealed class TassisSession implements QueueSession, TopicSession permits TassisXASession {

    private final TassisConnection connection;
    private final int acknowledgeMode;
    private final boolean transacted;
    private final Domain domain;
    private final List<SessionChild> children = new CopyOnWriteArrayList<>();
    // Guards the two lists below, which the session's thread and a concurrent close() both touch.
    private final ReentrantLock work = new ReentrantLock();
    private final List<BrokerConnection.Delivery> unsettled = new ArrayList<>();
    private final List<BrokerConnection.Outgoing> uncommittedSends = new ArrayList<>();
    // What a listener of a distributed session was given while it worked for no branch: kept apart,
    // so that a branch started during onMessage does not take it. Guarded by 'work'.
    private final List<BrokerConnection.Delivery> outsideBranches = new ArrayList<>();
    private volatile boolean closed;
    // Whether the session works for the branches of distributed transactions, and for one now.
    // The second is written under 'work'.
    private final boolean distributed;
    private volatile boolean inBranch;

    private static final System.Logger LOG = System.getLogger(TassisSession.class.getName());

    // Held around every onMessage call of this session: its listeners run one at a time (§6.2.13).
    private final ReentrantLock listeners = new ReentrantLock();
    // Signalled when a dispatcher waiting to call a listener should look again: the connection
    // was started, or its consumer was closed or lost its listener.
    private final Condition lookAgain = listeners.newCondition();
    // The thread currently inside a callback of this session, to refuse what callbacks may not do.
    private volatile Thread listenerThread;
    // The consumer whose listener is running, kept even if that listener removes itself.
    private final AtomicReference<TassisMessageConsumer> listeningConsumer = new AtomicReference<>();
    private volatile Thread completionThread;

    // Completion callbacks run one at a time, in send order, on a thread of their own (§7.3.8).
    // The executor and the count are guarded by 'work'.
    private ExecutorService completions;
    private boolean completionsShutDown;
    private int pendingCompletions;
    private final Condition completionsDone = work.newCondition();

    TassisSession(TassisConnection connection, int acknowledgeMode, Domain domain) {
        this(connection, acknowledgeMode, domain, false);
    }

    /** @param distributed whether this is the session of a distributed transaction: see the class */
    TassisSession(TassisConnection connection, int acknowledgeMode, Domain domain, boolean distributed) {
        this.connection = connection;
        this.domain = domain;
        this.acknowledgeMode = acknowledgeMode;
        this.transacted = acknowledgeMode == SESSION_TRANSACTED;
        this.distributed = distributed;
    }

    /** Sends now, or with the current transaction's commit (§6.2.7). */
    void send(BrokerConnection.Outgoing outgoing) throws JMSException {
        // Not held: an ordinary session, or one of a distributed transaction with no branch.
        if (!transacted || !heldForTheOutcome(outgoing)) {
            link().send(outgoing);
        }
    }

    /** Keeps the message for the commit of the transaction in progress, if there is one. */
    private boolean heldForTheOutcome(BrokerConnection.Outgoing outgoing) throws JMSException {
        work.lock();
        try {
            checkOpen();
            if (inTransaction()) {
                uncommittedSends.add(outgoing);
                return true;
            }
            return false;
        } finally {
            work.unlock();
        }
    }

    /** Whether what the session does now waits for the outcome of a transaction. */
    private boolean inTransaction() {
        return transacted && (!distributed || inBranch);
    }

    // ---- distributed transactions (chapter 11): for TassisXAResource, under 'work' -------

    ReentrantLock work() {
        return work;
    }

    boolean isShut() {
        return closed;
    }

    /** Makes the session work for a branch, starting from what was already done for it. */
    void associate(List<BrokerConnection.Outgoing> sends, List<BrokerConnection.Delivery> deliveries) {
        uncommittedSends.addAll(sends);
        unsettled.addAll(deliveries);
        inBranch = true;
    }

    /** Ends the session's work for its branch, and moves what it did for it to the two lists. */
    void dissociate(List<BrokerConnection.Outgoing> sends, List<BrokerConnection.Delivery> deliveries) {
        sends.addAll(uncommittedSends);
        deliveries.addAll(unsettled);
        uncommittedSends.clear();
        unsettled.clear();
        inBranch = false;
    }

    /** Rolls back the branches the session is not working for, as it closes. Under 'work'. */
    void abandonBranches() {
        // Only the session of a distributed transaction has branches: see TassisXASession.
    }

    /**
     * Takes responsibility for a delivery one of this session's consumers obtained, and returns
     * the message to hand to the application: {@code null} if there is no delivery, or if the
     * session was closed in the meantime, in which case the message goes back to its queue.
     */
    Message delivered(BrokerConnection.Delivery delivery) {
        return delivered(delivery, false);
    }

    /**
     * @param toAListener whether the message goes to a listener: an automatically acknowledged
     *        session then owns it until onMessage returns, where a receive settles it at once
     */
    private Message delivered(BrokerConnection.Delivery delivery, boolean toAListener) {
        if (delivery == null) {
            return null;
        }
        if (settlesOnDelivery() && !toAListener) {
            return delivery.message();
        }
        work.lock();
        try {
            if (closed) {
                // The application will not see this message: the delivery does not count.
                link().returnUndelivered(delivery);
                return null;
            }
            if (distributed && !inBranch && !toAListener) {
                // Associated with no branch: acknowledged at once. Decided here, under the lock a
                // transaction manager takes to change the association, and nowhere before: the
                // receive may have waited while the session joined or left a branch.
                return link().settle(delivery) ? delivery.message() : null;
            }
            if (acknowledgeMode == CLIENT_ACKNOWLEDGE) {
                delivery.message().onAcknowledge(this::acknowledgeAll);
            }
            if (distributed && !inBranch) {
                outsideBranches.add(delivery);
            } else {
                unsettled.add(delivery);
            }
        } finally {
            work.unlock();
        }
        return delivery.message();
    }

    /** {@code JMSContext.acknowledge()}: does nothing unless the session is client-acknowledged. */
    void acknowledge() throws IllegalStateException {
        checkOpen();
        if (acknowledgeMode == CLIENT_ACKNOWLEDGE) {
            acknowledgeAll();
        }
    }

    /** {@code Message.acknowledge()}: acknowledges everything this session has consumed (§6.2.10). */
    private void acknowledgeAll() throws IllegalStateException {
        work.lock();
        try {
            checkOpen();
            link().settle(unsettled);
            unsettled.clear();
        } finally {
            work.unlock();
        }
    }

    boolean automaticallyAcknowledged() {
        return !inTransaction() && acknowledgeMode != CLIENT_ACKNOWLEDGE;
    }

    /**
     * Whether a receive of this session has the broker settle the delivery as it makes it: when
     * the session will never answer for it. The session of a distributed transaction may, by
     * the time the message comes: it asks for nothing of the kind, and {@link #delivered} decides.
     */
    boolean settlesOnDelivery() {
        return !distributed && automaticallyAcknowledged();
    }

    /**
     * Stops answering for the message a listener has just been given, if the session is the one
     * to acknowledge it, so that the caller decides what becomes of it. A message that arrived
     * outside any branch of a distributed session is one, whatever the session works for now.
     *
     * @return false if it is not for the session to acknowledge, or if it no longer answers for
     *         it, because the listener called recover or the session was closed meanwhile: it has
     *         then been given back already
     */
    private boolean disown(BrokerConnection.Delivery delivery) {
        work.lock();
        try {
            return outsideBranches.remove(delivery) || automaticallyAcknowledged() && unsettled.remove(delivery);
        } finally {
            work.unlock();
        }
    }

    /** Gives every unsettled message back to the broker, to be redelivered (§6.2.11). */
    private void giveBackUnsettled() {
        link().redeliver(unsettled);
        unsettled.clear();
        link().redeliver(outsideBranches);
        outsideBranches.clear();
    }

    TassisConnection connection() {
        return connection;
    }

    /** A consumer with a listener was ended by the broker. */
    void consumerEnded(JMSException problem) {
        connection.consumerEnded(problem);
    }

    /** The broker, as this session's connection knows it. */
    BrokerConnection link() {
        return connection.link();
    }

    void forget(SessionChild child) {
        children.remove(child);
    }

    /**
     * A session being closed stays usable by its listener in progress, which the close is
     * waiting for: "all the facilities of the connection and its sessions must remain available
     * to those listeners until they return control" (Connection.close).
     */
    void checkOpen() throws IllegalStateException {
        if (closed && !inOwnListener()) {
            throw new IllegalStateException("the session is closed");
        }
    }

    // ---- messages ------------------------------------------------------

    @Override
    public BytesMessage createBytesMessage() throws JMSException {
        checkOpen();
        return new TassisBytesMessage();
    }

    @Override
    public MapMessage createMapMessage() throws JMSException {
        checkOpen();
        return new TassisMapMessage();
    }

    @Override
    public Message createMessage() throws JMSException {
        checkOpen();
        return new TassisMessage();
    }

    @Override
    public ObjectMessage createObjectMessage() throws JMSException {
        checkOpen();
        return new TassisObjectMessage();
    }

    @Override
    public ObjectMessage createObjectMessage(Serializable object) throws JMSException {
        ObjectMessage message = createObjectMessage();
        message.setObject(object);
        return message;
    }

    @Override
    public StreamMessage createStreamMessage() throws JMSException {
        checkOpen();
        return new TassisStreamMessage();
    }

    @Override
    public TextMessage createTextMessage() throws JMSException {
        checkOpen();
        return new TassisTextMessage();
    }

    @Override
    public TextMessage createTextMessage(String text) throws JMSException {
        TextMessage message = createTextMessage();
        message.setText(text);
        return message;
    }

    // ---- acknowledgement and transactions ------------------------------

    @Override
    public boolean getTransacted() throws JMSException {
        checkOpen();
        return transacted;
    }

    @Override
    public int getAcknowledgeMode() throws JMSException {
        checkOpen();
        return acknowledgeMode;
    }

    @Override
    public void commit() throws JMSException {
        checkOpen();
        if (!transacted) {
            throw new IllegalStateException("commit() on a session that is not transacted");
        }
        notDistributed("commit");
        awaitCompletions("commit");
        work.lock();
        try {
            checkOpen();
            try {
                // One request: the sends and the acknowledgements are made together, or not at all.
                link().commit(uncommittedSends, unsettled);
            } catch (CommitOutcomeUnknownException e) {
                // Over, one way or the other: what was not committed the broker gives back.
                uncommittedSends.clear();
                giveBackUnsettled();
                throw e;
            } catch (JMSException e) {
                // Nothing was sent: the whole transaction is rolled back.
                uncommittedSends.clear();
                giveBackUnsettled();
                TransactionRolledBackException rolledBack =
                        new TransactionRolledBackException("the transaction was rolled back: " + e.getMessage());
                rolledBack.setLinkedException(e);
                rolledBack.initCause(e);
                throw rolledBack;
            }
            uncommittedSends.clear();
            unsettled.clear();
        } finally {
            work.unlock();
        }
    }

    @Override
    public void rollback() throws JMSException {
        checkOpen();
        if (!transacted) {
            throw new IllegalStateException("rollback() on a session that is not transacted");
        }
        notDistributed("rollback");
        awaitCompletions("rollback");
        work.lock();
        try {
            checkOpen();
            uncommittedSends.clear();
            giveBackUnsettled();
        } finally {
            work.unlock();
        }
    }

    /** The outcome of a distributed transaction is its transaction manager's to decide (XASession). */
    private void notDistributed(String method) throws TransactionInProgressException {
        if (distributed) {
            throw new TransactionInProgressException(method + "() on the session of a distributed transaction:"
                    + " its transaction manager decides, through the XAResource");
        }
    }

    /**
     * Redelivers what the session has consumed and not acknowledged: for an automatically
     * acknowledged session, that is at most the message its listener is processing.
     */
    @Override
    public void recover() throws JMSException {
        checkOpen();
        if (transacted) {
            throw new IllegalStateException("recover() on a transacted session");
        }
        work.lock();
        try {
            checkOpen();
            giveBackUnsettled();
        } finally {
            work.unlock();
        }
    }

    /**
     * May be called from any thread (§2.14), and concurrently: every caller goes through the
     * children, whose own close is idempotent and returns only once they are quiet.
     */
    @Override
    public void close() throws JMSException {
        // Of the two behaviours §6.2 permits for a listener closing its own session, Tassis fails.
        if (inOwnListener()) {
            throw new IllegalStateException("close called by a message listener on its own session");
        }
        if (inOwnCompletion()) {
            throw new IllegalStateException("close called by a completion listener on its own session");
        }
        shut();
    }

    /** Closes the session whatever the calling thread; the connection uses it for its own close. */
    void shut() {
        closed = true;
        for (SessionChild child : children) {
            child.shut();
        }
        // A consumer waits for its dispatcher, but a listener that removed itself from its
        // consumer is still running with nobody waiting for it: the message it holds must not be
        // given back under it (§6.2.15).
        if (!inOwnListener()) {
            awaitListenerInProgress();
        }
        work.lock();
        try {
            // §7.3.4: the completion callbacks of the sends already made must have returned.
            while (pendingCompletions > 0) {
                completionsDone.awaitUninterruptibly();
            }
            completionsShutDown = true;
            if (completions != null) {
                completions.shutdown();
            }
            // The transaction in progress is rolled back, and closing acknowledges nothing (§6.1.8).
            uncommittedSends.clear();
            giveBackUnsettled();
            abandonBranches();
        } finally {
            work.unlock();
        }
        connection.forget(this);
    }

    // ---- message listeners (§8.7, §6.2.13) -------------------------------

    boolean inOwnListener() {
        return listenerThread == Thread.currentThread();
    }

    boolean inOwnCompletion() {
        return completionThread == Thread.currentThread();
    }

    /** Wakes the dispatchers that hold a message while they wait to be allowed to call a listener. */
    void resumeListeners() {
        listeners.lock();
        try {
            lookAgain.signalAll();
        } finally {
            listeners.unlock();
        }
    }

    /**
     * Returns once the listener in progress for {@code consumer} has returned; at once if the
     * running listener, if any, belongs to another consumer. Not to be called by a listener of
     * this session.
     */
    void awaitListenerOf(TassisMessageConsumer consumer) {
        if (listeningConsumer.get() == consumer) {
            awaitListenerInProgress();
        }
    }

    /** Returns once no listener of this session is running. */
    void awaitListenerInProgress() {
        listeners.lock();
        listeners.unlock();
    }

    /**
     * Hands a delivery to a consumer's listener, in turn with the other listeners of the session
     * and only while the connection is started. Called by the consumer's dispatcher thread.
     */
    void dispatch(TassisMessageConsumer consumer, BrokerConnection.Delivery delivery) {
        listeners.lock();
        try {
            MessageListener listener = consumer.listenerToCall();
            while (listener != null && !connection.isStarted()) {
                lookAgain.awaitUninterruptibly();
                listener = consumer.listenerToCall();
            }
            if (listener == null) {
                // Closed, or no longer listening: the message was never seen by the application.
                link().returnUndelivered(delivery);
                return;
            }
            Message message = delivered(delivery, true);
            if (message == null) {
                return;
            }
            listenerThread = Thread.currentThread();
            listeningConsumer.set(consumer);
            try {
                listener.onMessage(message);
                if (disown(delivery)) {
                    // §6.2.10: acknowledged when the listener has successfully returned.
                    link().settle(delivery);
                }
            } catch (RuntimeException | Error failure) {
                // An Error is handled like any other failure: the message must not stay in
                // limbo, and the consumer must keep listening.
                listenerFailed(delivery, failure);
            } finally {
                listenerThread = null;
                listeningConsumer.set(null);
            }
        } finally {
            listeners.unlock();
        }
    }

    /**
     * §8.7: with automatic acknowledgement the message is redelivered at once; in the other
     * modes the session carries on with the next message and the application decides.
     */
    private void listenerFailed(BrokerConnection.Delivery delivery, Throwable failure) {
        if (!disown(delivery)) {
            LOG.log(System.Logger.Level.WARNING, "a message listener threw an exception", failure);
        } else if (delivery.deliveryCount() < connection.maxListenerDeliveries()) {
            LOG.log(System.Logger.Level.WARNING,
                    "a message listener threw an exception; the message is redelivered", failure);
            link().redeliver(List.of(delivery));
        } else {
            link().settle(delivery);
            LOG.log(System.Logger.Level.ERROR, "a message listener threw an exception on each of "
                    + connection.maxListenerDeliveries() + " deliveries; the message is dropped", failure);
        }
    }

    // ---- completion listeners (§7.3) --------------------------------------

    /** Schedules the notification of a send that has just completed. */
    void completed(Runnable notification) {
        work.lock();
        try {
            pendingCompletions++;
            if (completionsShutDown) {
                // The session was closed while this send was being made. The message was sent,
                // so its listener is told, on a thread of its own since the executor is gone.
                Thread.ofVirtual().name("tassis-completions").start(() -> notifyCompletion(notification));
                return;
            }
            if (completions == null) {
                completions = Executors.newSingleThreadExecutor(Thread.ofVirtual().name("tassis-completions").factory());
            }
            completions.execute(() -> notifyCompletion(notification));
        } finally {
            work.unlock();
        }
    }

    private void notifyCompletion(Runnable notification) {
        completionThread = Thread.currentThread();
        try {
            notification.run();
        } catch (RuntimeException failure) {
            LOG.log(System.Logger.Level.WARNING, "a completion listener threw an exception", failure);
        } finally {
            completionThread = null;
            work.lock();
            try {
                pendingCompletions--;
                completionsDone.signalAll();
            } finally {
                work.unlock();
            }
        }
    }

    /**
     * Blocks until the completion callbacks of the sends already made have returned (§7.3.4),
     * which a completion callback itself cannot ask for.
     */
    void awaitCompletions(String method) throws IllegalStateException {
        if (inOwnCompletion()) {
            throw new IllegalStateException(method + " called by a completion listener on its own session");
        }
        work.lock();
        try {
            while (pendingCompletions > 0) {
                completionsDone.awaitUninterruptibly();
            }
        } finally {
            work.unlock();
        }
    }

    // ---- producers and consumers ---------------------------------------

    @Override
    public MessageProducer createProducer(Destination destination) throws JMSException {
        checkOpen();
        if (destination != null) {
            Destinations.resolve(destination);
        }
        return register(new TassisMessageProducer(this, destination));
    }

    @Override
    public QueueSender createSender(Queue queue) throws JMSException {
        return (QueueSender) createProducer(queue);
    }

    @Override
    public TopicPublisher createPublisher(Topic topic) throws JMSException {
        return (TopicPublisher) createProducer(topic);
    }

    @Override
    public MessageConsumer createConsumer(Destination destination) throws JMSException {
        return createConsumer(destination, null, false);
    }

    @Override
    public MessageConsumer createConsumer(Destination destination, String messageSelector) throws JMSException {
        return createConsumer(destination, messageSelector, false);
    }

    /** On a queue {@code noLocal} is ignored: it only applies to topics (§8.3.1). */
    @Override
    public MessageConsumer createConsumer(Destination destination, String messageSelector, boolean noLocal)
            throws JMSException {
        checkOpen();
        Destinations.Address address = Destinations.resolve(destination);
        Selector selector = Selector.parse(messageSelector);
        if (!address.consumableBy(connection)) {
            throw new JMSException("temporary destination " + destination + " belongs to another connection");
        }
        if (address.topic()) {
            return subscribe(destination, address, null, false, false, noLocal, selector);
        }
        return register(new TassisMessageConsumer(this, destination, false, selector,
                link().attach(address.name(), address.temporary(), selector)));
    }

    @Override
    public QueueReceiver createReceiver(Queue queue) throws JMSException {
        return createReceiver(queue, null);
    }

    @Override
    public QueueReceiver createReceiver(Queue queue, String messageSelector) throws JMSException {
        checkOpen();
        Destinations.queue(queue);
        return (QueueReceiver) createConsumer(queue, messageSelector, false);
    }

    @Override
    public TopicSubscriber createSubscriber(Topic topic) throws JMSException {
        return createSubscriber(topic, null, false);
    }

    @Override
    public TopicSubscriber createSubscriber(Topic topic, String messageSelector, boolean noLocal)
            throws JMSException {
        checkOpen();
        Destinations.topic(topic);
        return (TopicSubscriber) createConsumer(topic, messageSelector, noLocal);
    }

    @Override
    public QueueBrowser createBrowser(Queue queue) throws JMSException {
        return createBrowser(queue, null);
    }

    @Override
    public QueueBrowser createBrowser(Queue queue, String messageSelector) throws JMSException {
        checkOpen();
        notForA(Domain.TOPIC, "createBrowser");
        Destinations.queue(queue);
        return register(new TassisQueueBrowser(this, queue, Selector.parse(messageSelector)));
    }

    /**
     * Makes the session responsible for closing {@code child}. A concurrent close either sees the
     * child in the list, or has already raised the flag checked here: never neither.
     */
    private <T extends SessionChild> T register(T child) throws IllegalStateException {
        children.add(child);
        if (closed) {
            child.shut();
            throw new IllegalStateException("the session is closed");
        }
        return child;
    }

    /** §9.2: a domain-specific session rejects the inherited methods of the other domain. */
    private void notForA(Domain other, String method) throws IllegalStateException {
        if (domain == other) {
            throw new IllegalStateException(
                    method + " is not available on a " + (other == Domain.QUEUE ? "QueueSession" : "TopicSession"));
        }
    }

    // ---- subscriptions (§8.3) -------------------------------------------

    private TassisMessageConsumer subscribe(Destination topic, Destinations.Address address, String name,
            boolean durable, boolean shared, boolean noLocal, Selector selector) throws JMSException {
        BrokerConnection.Subscribing request = new BrokerConnection.Subscribing(address.name(),
                address.temporary(), name, durable, shared, noLocal, selector, false);
        return register(new TassisMessageConsumer(this, topic, noLocal, selector, link().subscribe(request)));
    }

    private TassisMessageConsumer subscribeByName(String method, Topic topic, String name, String messageSelector,
            boolean durable, boolean shared, boolean noLocal) throws JMSException {
        checkOpen();
        notForA(Domain.QUEUE, method);
        Destinations.Address address = Destinations.topic(topic);
        Selector selector = Selector.parse(messageSelector);
        if (name == null || name.isEmpty()) {
            throw new JMSException("a subscription name must not be null or empty");
        }
        if (durable && !shared && connection.clientId() == null) {
            throw new IllegalStateException("an unshared durable subscription needs a client identifier");
        }
        if (!address.consumableBy(connection)) {
            throw new JMSException("temporary topic " + topic + " belongs to another connection");
        }
        return subscribe(topic, address, name, durable, shared, noLocal, selector);
    }

    @Override
    public TopicSubscriber createDurableSubscriber(Topic topic, String name) throws JMSException {
        return subscribeByName("createDurableSubscriber", topic, name, null, true, false, false);
    }

    @Override
    public TopicSubscriber createDurableSubscriber(Topic topic, String name, String messageSelector,
            boolean noLocal) throws JMSException {
        return subscribeByName("createDurableSubscriber", topic, name, messageSelector, true, false, noLocal);
    }

    @Override
    public MessageConsumer createDurableConsumer(Topic topic, String name) throws JMSException {
        return subscribeByName("createDurableConsumer", topic, name, null, true, false, false);
    }

    @Override
    public MessageConsumer createDurableConsumer(Topic topic, String name, String messageSelector,
            boolean noLocal) throws JMSException {
        return subscribeByName("createDurableConsumer", topic, name, messageSelector, true, false, noLocal);
    }

    @Override
    public MessageConsumer createSharedConsumer(Topic topic, String sharedSubscriptionName) throws JMSException {
        return subscribeByName("createSharedConsumer", topic, sharedSubscriptionName, null, false, true, false);
    }

    @Override
    public MessageConsumer createSharedConsumer(Topic topic, String sharedSubscriptionName, String messageSelector)
            throws JMSException {
        return subscribeByName("createSharedConsumer", topic, sharedSubscriptionName, messageSelector, false, true,
                false);
    }

    @Override
    public MessageConsumer createSharedDurableConsumer(Topic topic, String name) throws JMSException {
        return subscribeByName("createSharedDurableConsumer", topic, name, null, true, true, false);
    }

    @Override
    public MessageConsumer createSharedDurableConsumer(Topic topic, String name, String messageSelector)
            throws JMSException {
        return subscribeByName("createSharedDurableConsumer", topic, name, messageSelector, true, true, false);
    }

    @Override
    public void unsubscribe(String name) throws JMSException {
        checkOpen();
        notForA(Domain.QUEUE, "unsubscribe");
        link().unsubscribe(name, false);
    }

    // ---- destinations --------------------------------------------------

    @Override
    public Queue createQueue(String queueName) throws JMSException {
        checkOpen();
        notForA(Domain.TOPIC, "createQueue");
        if (queueName == null || queueName.isEmpty()) {
            throw new JMSException("a queue name must not be null or empty");
        }
        return new TassisQueue(queueName);
    }

    @Override
    public Topic createTopic(String topicName) throws JMSException {
        checkOpen();
        notForA(Domain.QUEUE, "createTopic");
        if (topicName == null || topicName.isEmpty()) {
            throw new JMSException("a topic name must not be null or empty");
        }
        return new TassisTopic(topicName);
    }

    @Override
    public TemporaryQueue createTemporaryQueue() throws JMSException {
        checkOpen();
        notForA(Domain.TOPIC, "createTemporaryQueue");
        return connection.createTemporaryQueue();
    }

    @Override
    public TemporaryTopic createTemporaryTopic() throws JMSException {
        checkOpen();
        notForA(Domain.QUEUE, "createTemporaryTopic");
        return connection.createTemporaryTopic();
    }

    // ---- application server facilities: optional (§11) -----------------

    @Override
    public MessageListener getMessageListener() {
        throw new UnsupportedOperationException("Session.getMessageListener: optional (§11), not on the ROADMAP");
    }

    @Override
    public void setMessageListener(MessageListener listener) {
        throw new UnsupportedOperationException("Session.setMessageListener: optional (§11), not on the ROADMAP");
    }

    @Override
    public void run() {
        throw new UnsupportedOperationException("Session.run: optional (§11), not on the ROADMAP");
    }
}
