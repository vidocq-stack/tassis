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
import io.vidocq.tassis.core.internal.broker.BrokerConnection.BranchId;
import jakarta.jms.JMSException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;
import javax.transaction.xa.XAException;
import javax.transaction.xa.XAResource;
import javax.transaction.xa.Xid;

/**
 * What a transaction manager drives a session through (Jakarta Messaging 3.1 chapter 11, and
 * the XA interface of the JTA specification it refers to).
 *
 * <p>A branch that is not prepared lives here, with the session: it is the work the session did
 * between a {@code start} and an {@code end}, and it is rolled back if the session closes.
 * {@code prepare} hands it to the broker, which keeps it whatever becomes of the session and of
 * its connection: a prepared branch is committed or rolled back by name, through any resource
 * of the same broker. That is what {@link #recover} is for.
 *
 * <p>Everything here is guarded by the session's {@code work} lock, the one that guards the
 * work of the session itself.
 */
final class TassisXAResource implements XAResource {

    private enum State {
        /** The session works for the branch. */
        ASSOCIATED,
        /** The session left the branch for a while ({@code TMSUSPEND}). */
        SUSPENDED,
        /** The work is done ({@code TMSUCCESS}, {@code TMFAIL}): the outcome is awaited. */
        ENDED
    }

    /** A branch that is not prepared, and the work done for it while the session was elsewhere. */
    private static final class Branch {

        private final BranchId id;
        private final List<BrokerConnection.Outgoing> sends = new ArrayList<>();
        private final List<BrokerConnection.Delivery> deliveries = new ArrayList<>();
        private State state;
        // Why the branch can only be rolled back, as an XA_RB code; 0 if it can commit.
        private int doomed;
        // Rolled back by the transaction manager while the session worked for it: nothing is left
        // to complete, and the branch only stays until the session leaves it.
        private boolean rolledBack;
        private Thread timer;

        private Branch(BranchId id) {
            this.id = id;
        }
    }

    private static final String THE_BRANCH = "the branch ";
    private static final String NO_BRANCH = "no branch ";

    private final TassisSession session;
    private final ReentrantLock work;
    private final Map<BranchId, Branch> branches = new HashMap<>();
    private Branch associated;
    // In seconds; 0 for no limit, which is the default.
    private int timeout;

    TassisXAResource(TassisSession session) {
        this.session = session;
        this.work = session.work();
    }

    private static XAException failure(int errorCode, String reason) {
        XAException failure = new XAException(reason);
        failure.errorCode = errorCode;
        return failure;
    }

    private static XAException failure(int errorCode, String reason, Throwable cause) {
        XAException failure = failure(errorCode, reason + ": " + cause.getMessage());
        failure.initCause(cause);
        return failure;
    }

    private static BranchId name(Xid xid) throws XAException {
        if (xid == null || xid.getGlobalTransactionId() == null || xid.getBranchQualifier() == null) {
            throw failure(XAException.XAER_INVAL, "no transaction branch identifier");
        }
        return new BranchId(xid.getFormatId(), xid.getGlobalTransactionId(), xid.getBranchQualifier());
    }

    /** The branch of that name that is not prepared. Under the lock. */
    private Branch known(BranchId id) throws XAException {
        Branch branch = branches.get(id);
        if (branch == null || branch.rolledBack) {
            throw failure(XAException.XAER_NOTA, NO_BRANCH + id + " is in progress on this session");
        }
        return branch;
    }

    // ---- association --------------------------------------------------------

    @Override
    public void start(Xid xid, int flags) throws XAException {
        BranchId id = name(xid);
        work.lock();
        try {
            if (session.isShut()) {
                throw failure(XAException.XAER_RMFAIL, "the session is closed");
            }
            // The transaction manager is done with a branch it rolled back: a new start leaves it.
            if (associated != null && associated.rolledBack) {
                drop(associated);
            }
            Branch branch;
            switch (flags) {
                case TMNOFLAGS -> {
                    if (branches.containsKey(id) || session.link().holdsPrepared(id)) {
                        throw failure(XAException.XAER_DUPID, THE_BRANCH + id + " is in progress already");
                    }
                    notAssociated();
                    branch = new Branch(id);
                    branches.put(id, branch);
                    watch(branch);
                }
                case TMJOIN -> {
                    branch = known(id);
                    notAssociated();
                    if (branch.state != State.ENDED) {
                        throw failure(XAException.XAER_PROTO, THE_BRANCH + id + " is suspended: resume it");
                    }
                }
                case TMRESUME -> {
                    branch = known(id);
                    notAssociated();
                    if (branch.state != State.SUSPENDED) {
                        throw failure(XAException.XAER_PROTO, THE_BRANCH + id + " is not suspended");
                    }
                }
                default -> throw failure(XAException.XAER_INVAL, "start with the flags " + flags);
            }
            session.associate(branch.sends, branch.deliveries);
            branch.sends.clear();
            branch.deliveries.clear();
            branch.state = State.ASSOCIATED;
            associated = branch;
        } finally {
            work.unlock();
        }
    }

    private void notAssociated() throws XAException {
        if (associated != null) {
            throw failure(XAException.XAER_PROTO, "the session works for the branch " + associated.id + " already");
        }
    }

    @Override
    public void end(Xid xid, int flags) throws XAException {
        BranchId id = name(xid);
        work.lock();
        try {
            if (associated != null && associated.rolledBack && associated.id.equals(id)) {
                int code = associated.doomed;
                drop(associated);
                throw failure(code, THE_BRANCH + id + " has been rolled back already");
            }
            Branch branch = known(id);
            if (flags != TMSUCCESS && flags != TMFAIL && flags != TMSUSPEND) {
                throw failure(XAException.XAER_INVAL, "end with the flags " + flags);
            }
            if (branch.state == State.ENDED || flags == TMSUSPEND && branch.state != State.ASSOCIATED) {
                throw failure(XAException.XAER_PROTO, "the session does not work for the branch " + id);
            }
            leave(branch);
            branch.state = flags == TMSUSPEND ? State.SUSPENDED : State.ENDED;
            if (flags == TMFAIL && branch.doomed == 0) {
                branch.doomed = XAException.XA_RBROLLBACK;
            }
            if (branch.doomed == XAException.XA_RBTIMEOUT) {
                throw failure(XAException.XA_RBTIMEOUT, THE_BRANCH + id + " timed out and can only be rolled back");
            }
        } finally {
            work.unlock();
        }
    }

    /** Takes from the session what it did for the branch, if it works for it. Under the lock. */
    private void leave(Branch branch) {
        if (associated == branch) {
            session.dissociate(branch.sends, branch.deliveries);
            associated = null;
        }
    }

    /** Leaves the branch the session works for, drops what it did since, and forgets it. */
    private void drop(Branch branch) {
        leave(branch);
        discard(branch);
    }

    // ---- outcome ------------------------------------------------------------

    @Override
    public int prepare(Xid xid) throws XAException {
        BranchId id = name(xid);
        awaitCompletions("prepare");
        work.lock();
        try {
            Branch branch = ended(id);
            if (branch.sends.isEmpty() && branch.deliveries.isEmpty()) {
                forget(branch);
                return XA_RDONLY;
            }
            try {
                session.link().prepare(id, branch.sends, branch.deliveries);
            } catch (JMSException e) {
                discard(branch);
                throw failure(XAException.XA_RBROLLBACK, THE_BRANCH + id + " cannot commit and is rolled back", e);
            }
            // The broker answers for the branch from now on.
            forget(branch);
            return XA_OK;
        } finally {
            work.unlock();
        }
    }

    @Override
    public void commit(Xid xid, boolean onePhase) throws XAException {
        BranchId id = name(xid);
        if (!onePhase) {
            work.lock();
            try {
                Branch branch = branches.get(id);
                if (branch != null && !branch.rolledBack) {
                    throw failure(XAException.XAER_PROTO, THE_BRANCH + id + " is not prepared");
                }
            } finally {
                work.unlock();
            }
            try {
                if (!session.link().commitPrepared(id)) {
                    throw failure(XAException.XAER_NOTA, "the broker holds no prepared branch " + id);
                }
            } catch (JMSException e) {
                throw failure(XAException.XAER_RMFAIL, THE_BRANCH + id + " could not be committed", e);
            }
            return;
        }
        awaitCompletions("commit");
        work.lock();
        try {
            Branch branch = ended(id);
            try {
                // One request, like the commit of a session: all of it or none of it.
                session.link().commit(branch.sends, branch.deliveries);
            } catch (JMSException e) {
                discard(branch);
                throw failure(XAException.XA_RBROLLBACK, THE_BRANCH + id + " could not commit and is rolled back", e);
            }
            forget(branch);
        } finally {
            work.unlock();
        }
    }

    /**
     * The branch of that name, whose work is done and which may commit. One that may not is
     * rolled back here, which is what a resource manager that answers with a rollback code has
     * done. Under the lock.
     */
    private Branch ended(BranchId id) throws XAException {
        if (!branches.containsKey(id) && session.link().holdsPrepared(id)) {
            // Not unknown: it is in doubt, and a second phase is the only thing left to ask for.
            throw failure(XAException.XAER_PROTO, THE_BRANCH + id + " is prepared already");
        }
        Branch branch = known(id);
        if (branch.state != State.ENDED) {
            throw failure(XAException.XAER_PROTO, "the work of the branch " + id + " is not ended");
        }
        if (branch.doomed != 0) {
            discard(branch);
            throw failure(branch.doomed, THE_BRANCH + id + " is rolled back");
        }
        return branch;
    }

    @Override
    public void rollback(Xid xid) throws XAException {
        BranchId id = name(xid);
        if (rolledBackHere(id)) {
            return;
        }
        try {
            if (!session.link().rollbackPrepared(id)) {
                throw failure(XAException.XAER_NOTA, NO_BRANCH + id + " is in progress or prepared");
            }
        } catch (JMSException e) {
            throw failure(XAException.XAER_RMFAIL, THE_BRANCH + id + " could not be rolled back", e);
        }
    }

    /**
     * Rolls back the branch of that name if it is not prepared, and tells whether it did. If the
     * session still works for it, it goes on doing so: what it does from now on must not be sent
     * or acknowledged as if there were no transaction, and is dropped when it leaves the branch.
     */
    private boolean rolledBackHere(BranchId id) {
        work.lock();
        try {
            Branch branch = branches.get(id);
            if (branch == null || branch.rolledBack) {
                return false;
            }
            if (associated == branch) {
                undoAssociated(branch);
                branch.rolledBack = true;
                if (branch.doomed == 0) {
                    branch.doomed = XAException.XA_RBROLLBACK;
                }
                stopTimer(branch);
            } else {
                discard(branch);
            }
            return true;
        } finally {
            work.unlock();
        }
    }

    /** Drops what a branch sent, gives back what it consumed, and forgets it. Under the lock. */
    private void discard(Branch branch) {
        undo(branch);
        forget(branch);
    }

    /** Under the lock. A delivery the connection lost already is skipped by the broker. */
    private void undo(Branch branch) {
        branch.sends.clear();
        session.link().redeliver(branch.deliveries);
        branch.deliveries.clear();
    }

    /** Undoes what the branch did so far, and has the session go on working for it. Under the lock. */
    private void undoAssociated(Branch branch) {
        session.dissociate(branch.sends, branch.deliveries);
        undo(branch);
        session.associate(List.of(), List.of());
    }

    /** Under the lock. */
    private void forget(Branch branch) {
        branches.remove(branch.id);
        stopTimer(branch);
    }

    private static void stopTimer(Branch branch) {
        if (branch.timer != null && branch.timer != Thread.currentThread()) {
            branch.timer.interrupt();
        }
    }

    /** Tassis never decides the outcome of a branch by itself: there is nothing to forget. */
    @Override
    public void forget(Xid xid) throws XAException {
        throw failure(XAException.XAER_NOTA, NO_BRANCH + name(xid) + " was completed heuristically");
    }

    /** The session that owns this resource is closing: under its lock. */
    void sessionClosed() {
        // The branch the session works for went with the session's own work.
        associated = null;
        for (Branch branch : List.copyOf(branches.values())) {
            discard(branch);
        }
    }

    private void awaitCompletions(String method) throws XAException {
        try {
            // §7.3.4: the completion callbacks of the sends already made must have returned.
            session.awaitCompletions(method);
        } catch (JMSException e) {
            throw failure(XAException.XAER_PROTO, method + " cannot be asked for from here", e);
        }
    }

    // ---- recovery -------------------------------------------------------------

    /** The prepared branches of the broker, whichever session prepared them, all in one scan. */
    @Override
    public Xid[] recover(int flag) throws XAException {
        if ((flag & ~(TMSTARTRSCAN | TMENDRSCAN)) != 0) {
            throw failure(XAException.XAER_INVAL, "recover with the flags " + flag);
        }
        if ((flag & TMSTARTRSCAN) == 0) {
            return new Xid[0];
        }
        try {
            return session.link().preparedBranches().stream().map(TassisXid::new).toArray(Xid[]::new);
        } catch (JMSException e) {
            throw failure(XAException.XAER_RMFAIL, "the prepared branches could not be read", e);
        }
    }

    /**
     * Each session is a resource manager of its own: the same transaction on two sessions is
     * two branches, which neither see each other's work nor need to. Always correct, and what
     * lets a branch be the work of one session.
     */
    @Override
    public boolean isSameRM(XAResource other) {
        return other == this;
    }

    // ---- timeout --------------------------------------------------------------

    @Override
    public int getTransactionTimeout() {
        work.lock();
        try {
            return timeout;
        } finally {
            work.unlock();
        }
    }

    /** For the branches started from now on. A prepared branch never times out. */
    @Override
    public boolean setTransactionTimeout(int seconds) throws XAException {
        if (seconds < 0) {
            throw failure(XAException.XAER_INVAL, "a negative transaction timeout");
        }
        work.lock();
        try {
            timeout = seconds;
        } finally {
            work.unlock();
        }
        return true;
    }

    /** Starts the thread that rolls the branch back if it is not prepared in time. Under the lock. */
    private void watch(Branch branch) {
        if (timeout == 0) {
            return;
        }
        Duration limit = Duration.ofSeconds(timeout);
        branch.timer = Thread.ofVirtual().name("tassis-xa-timeout").start(() -> {
            try {
                Thread.sleep(limit);
            } catch (InterruptedException _) {
                // The branch completed before its deadline.
                Thread.currentThread().interrupt();
                return;
            }
            expire(branch);
        });
    }

    /**
     * The deadline of a branch has come: what it did is undone at once, so that the messages it
     * holds are free again, and the branch stays known as one that can only be rolled back, so
     * that the transaction manager is told. If the session still works for it, what it does
     * from now on waits for that rollback like the rest.
     */
    private void expire(Branch branch) {
        work.lock();
        try {
            if (branches.get(branch.id) != branch || branch.rolledBack) {
                return;
            }
            branch.doomed = XAException.XA_RBTIMEOUT;
            if (associated == branch) {
                undoAssociated(branch);
            } else {
                undo(branch);
            }
        } finally {
            work.unlock();
        }
    }
}
