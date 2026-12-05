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
package io.vidocq.tassis.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.vidocq.tassis.amqp.internal.messaging.Accepted;
import io.vidocq.tassis.amqp.internal.messaging.AmqpMessage;
import io.vidocq.tassis.amqp.internal.messaging.AmqpValue;
import io.vidocq.tassis.amqp.internal.messaging.Rejected;
import io.vidocq.tassis.amqp.internal.security.SaslInit;
import io.vidocq.tassis.amqp.internal.security.SaslMechanisms;
import io.vidocq.tassis.amqp.internal.security.SaslOutcome;
import io.vidocq.tassis.amqp.internal.transactions.Declared;
import io.vidocq.tassis.amqp.internal.transactions.Discharge;
import io.vidocq.tassis.amqp.internal.transport.AmqpError;
import io.vidocq.tassis.amqp.internal.transport.Attach;
import io.vidocq.tassis.amqp.internal.transport.Begin;
import io.vidocq.tassis.amqp.internal.transport.Close;
import io.vidocq.tassis.amqp.internal.transport.Detach;
import io.vidocq.tassis.amqp.internal.transport.Disposition;
import io.vidocq.tassis.amqp.internal.transport.Flow;
import io.vidocq.tassis.amqp.internal.transport.Frame;
import io.vidocq.tassis.amqp.internal.transport.Open;
import io.vidocq.tassis.amqp.internal.transport.ProtocolHeader;
import io.vidocq.tassis.amqp.internal.transport.Transfer;
import io.vidocq.tassis.amqp.internal.types.Binary;
import io.vidocq.tassis.amqp.internal.types.Symbol;
import io.vidocq.tassis.core.TassisConnectionFactory;
import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import jakarta.jms.MessageProducer;
import jakarta.jms.Session;
import jakarta.jms.TransactionRolledBackException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * What the client says of a commit (Jakarta Messaging §6.2.7), against a broker that stops
 * answering or refuses where each test says: "rolled back" only for a transaction that cannot
 * have taken effect, and success only for one the broker said it made.
 */
@Timeout(20)
class ClientCommitOutcomeTest {

    /** What the broker is asked, in the order of a commit. */
    private enum Step {
        SEND, DECLARE, DISCHARGE
    }

    private enum Answer {
        ACCEPT, REFUSE, HANG_UP,
        /** Accepts, and says so only once the client has sent something more to the coordinator. */
        ACCEPT_LATER
    }

    private interface Behaviour {
        Answer to(Step step);
    }

    private static final class FakeBroker {
        /** What the coordinator was asked, in order: "declare", "commit 1", "rollback 2". */
        final List<String> asked = new ArrayList<>();
        int declared;
        boolean received;
        Disposition held;
    }

    private static final byte[] MESSAGE = AmqpMessage.ofBody(new AmqpValue("work")).encode();

    @Test
    void aCommitOfOneSendWhoseAnswerNeverComesIsNotSaidRolledBack() {
        JMSException failure = assertThrows(JMSException.class,
                () -> commit(1, false, step -> Answer.HANG_UP));
        assertFalse(failure instanceof TransactionRolledBackException, failure.getMessage());
    }

    @Test
    void aCommitWhoseDischargeAnswerNeverComesIsNotSaidRolledBack() {
        JMSException failure = assertThrows(JMSException.class,
                () -> commit(2, false, step -> step == Step.DISCHARGE ? Answer.HANG_UP : Answer.ACCEPT));
        assertFalse(failure instanceof TransactionRolledBackException, failure.getMessage());
    }

    @Test
    void aCommitCutBeforeItsDischargeIsRolledBack() {
        assertThrows(TransactionRolledBackException.class,
                () -> commit(2, false, step -> step == Step.DECLARE ? Answer.HANG_UP : Answer.ACCEPT));
    }

    @Test
    void aSendTheBrokerRefusesRollsTheCommitBack() {
        assertThrows(TransactionRolledBackException.class, () -> commit(1, false, step -> Answer.REFUSE));
    }

    @Test
    void aSendRefusedInATransactionRollsItBackWhateverBecomesOfTheDischarge() {
        assertThrows(TransactionRolledBackException.class, () -> commit(2, false, step -> switch (step) {
            case DECLARE -> Answer.ACCEPT;
            case SEND -> Answer.REFUSE;
            case DISCHARGE -> Answer.HANG_UP;
        }));
    }

    @Test
    void aDischargeTheBrokerRefusesRollsTheCommitBack() {
        assertThrows(TransactionRolledBackException.class,
                () -> commit(2, false, step -> step == Step.DISCHARGE ? Answer.REFUSE : Answer.ACCEPT));
    }

    @Test
    void aCommitOfReceiptsReturnsOnceTheBrokerHasMadeIt() throws Exception {
        FakeBroker broker = commit(0, true, step -> Answer.ACCEPT);

        assertEquals(List.of("declare", "commit 1", "declare"), broker.asked);
    }

    @Test
    void theNextTransactionIsDeclaredWithoutWaitingForTheOutcomeOfTheCommit() throws Exception {
        FakeBroker broker = commit(2, false,
                step -> step == Step.DISCHARGE ? Answer.ACCEPT_LATER : Answer.ACCEPT);

        assertEquals(List.of("declare", "commit 1", "declare"), broker.asked);
    }

    @Test
    void theNextCommitUsesTheTransactionDeclaredAhead() throws Exception {
        FakeBroker broker = commit(2, 2, 0, false, step -> Answer.ACCEPT);

        assertEquals(List.of("declare", "commit 1", "declare", "commit 2", "declare"), broker.asked);
    }

    @Test
    void aTransactionDeclaredLongAgoIsRolledBackAndAnotherDeclared() throws Exception {
        // A broker may have forgotten it: the commit would then fail for nothing.
        FakeBroker broker = commit(2, 2, 1_500, false, step -> Answer.ACCEPT);

        assertEquals(List.of("declare", "commit 1", "declare", "rollback 2", "declare", "commit 3", "declare"),
                broker.asked);
    }

    @Test
    void aDeclareAheadThatIsRefusedIsAskedAgain() throws Exception {
        AtomicInteger declares = new AtomicInteger();
        FakeBroker broker = commit(2, 2, 0, false,
                step -> step == Step.DECLARE && declares.incrementAndGet() == 2 ? Answer.REFUSE : Answer.ACCEPT);

        assertEquals(List.of("declare", "commit 1", "declare", "declare", "commit 3", "declare"), broker.asked);
    }

    @Test
    void aCommitOfReceiptsWhoseAnswerNeverComesFails() {
        JMSException failure = assertThrows(JMSException.class,
                () -> commit(0, true, step -> step == Step.DISCHARGE ? Answer.HANG_UP : Answer.ACCEPT));
        assertFalse(failure instanceof TransactionRolledBackException, failure.getMessage());
    }

    private static FakeBroker commit(int sends, boolean receive, Behaviour behaviour) throws Exception {
        return commit(1, sends, 0, receive, behaviour);
    }

    /**
     * Receives a message if asked to, then, so many times, sends so many and commits, with a
     * pause between two, against a broker of that behaviour.
     */
    private static FakeBroker commit(int commits, int sends, long pause, boolean receive, Behaviour behaviour)
            throws Exception {
        FakeBroker state = new FakeBroker();
        try (ServerSocket listening = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
                ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            CompletableFuture<Void> broker = CompletableFuture.runAsync(() -> {
                try (Wire wire = new Wire(listening.accept())) {
                    serve(wire, state, behaviour);
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            }, executor);
            TassisConnectionFactory factory =
                    TassisConnectionFactory.fromUrl("tassis:amqp://localhost:" + listening.getLocalPort());
            try (Connection connection = factory.createConnection()) {
                Session session = connection.createSession(Session.SESSION_TRANSACTED);
                if (receive) {
                    connection.start();
                    assertNotNull(session.createConsumer(session.createQueue("in")).receive(10_000));
                }
                MessageProducer producer = session.createProducer(session.createQueue("out"));
                for (int c = 0; c < commits; c++) {
                    if (c > 0 && pause > 0) {
                        // The client lets time pass, and the broker stays.
                        assertThrows(TimeoutException.class, () -> broker.get(pause, TimeUnit.MILLISECONDS));
                    }
                    for (int i = 0; i < sends; i++) {
                        producer.send(session.createTextMessage("result"));
                    }
                    session.commit();
                }
            } finally {
                broker.join();
            }
        }
        return state;
    }

    /** Stands for the broker until the client closes the connection, or until it hangs up. */
    private static void serve(Wire wire, FakeBroker state, Behaviour behaviour) throws Exception {
        assertEquals(ProtocolHeader.SASL, wire.header());
        wire.write(ProtocolHeader.SASL.octets());
        wire.send(Frame.sasl(new SaslMechanisms(List.of(Symbol.of("ANONYMOUS")))));
        wire.expect(SaslInit.class);
        wire.send(Frame.sasl(new SaslOutcome(0, null)));
        assertEquals(ProtocolHeader.AMQP, wire.header());
        wire.write(ProtocolHeader.AMQP.octets());
        wire.expect(Open.class);
        wire.expect(Begin.class);
        wire.send(new Open("broker", null, Wire.MAX_FRAME_SIZE, 0, null, null, null,
                List.of(Symbol.of("ANONYMOUS-RELAY")), null, null));
        wire.send(new Begin(0, 0L, 1000L, 1000L, null, null, null, null));
        Long coordinator = null;
        while (true) {
            Frame frame = wire.next();
            if (frame.body() instanceof Attach attach) {
                wire.send(new Attach(attach.name(), attach.handle(), !attach.role(), null, null, attach.source(),
                        attach.target(), null, null, attach.role() ? 0L : null, null, null, null, null));
                if (!attach.role()) {
                    wire.send(new Flow(0L, 1000L, 0L, 1000L, attach.handle(), 0L, 100L, null, null, null, null));
                    if (attach.name().equals("tassis-coordinator")) {
                        coordinator = attach.handle();
                    }
                }
            } else if (frame.body() instanceof Flow flow && flow.handle() != null && !state.received
                    && flow.linkCredit() != null && flow.linkCredit() > 0) {
                // Only a link the client receives by is sent a flow with a handle.
                state.received = true;
                wire.send(Frame.amqp(0, new Transfer(flow.handle(), 0L, Binary.of(0), 0L, false, false, null, null,
                        null, null, null), Binary.wrap(MESSAGE)));
            } else if (frame.body() instanceof Transfer transfer) {
                Step step = Step.SEND;
                if (transfer.handle().equals(coordinator)) {
                    Object request = ((AmqpValue) AmqpMessage.decode(frame.payload().bytes()).body().get(0)).value();
                    if (request instanceof Discharge discharge) {
                        step = Step.DISCHARGE;
                        state.asked.add((Boolean.TRUE.equals(discharge.fail()) ? "rollback " : "commit ")
                                + discharge.txnId().bytes()[0]);
                    } else {
                        step = Step.DECLARE;
                        state.asked.add("declare");
                        state.declared++;
                    }
                    if (state.held != null) {
                        wire.send(state.held);
                        state.held = null;
                    }
                }
                Answer answer = behaviour.to(step);
                if (answer == Answer.HANG_UP) {
                    return;
                }
                Object outcome = answer == Answer.REFUSE
                        ? new Rejected(new AmqpError(Symbol.of("amqp:not-allowed"), "no", null))
                        : step == Step.DECLARE ? new Declared(Binary.of(state.declared)) : new Accepted();
                Disposition said =
                        new Disposition(true, transfer.deliveryId(), transfer.deliveryId(), true, outcome, null);
                if (answer == Answer.ACCEPT_LATER) {
                    state.held = said;
                } else {
                    wire.send(said);
                }
            } else if (frame.body() instanceof Detach detach) {
                wire.send(new Detach(detach.handle(), detach.closed(), null));
            } else if (frame.body() instanceof Close) {
                wire.send(new Close(null));
                return;
            }
        }
    }
}
