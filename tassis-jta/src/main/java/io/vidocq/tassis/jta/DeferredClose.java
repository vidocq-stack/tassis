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

import java.util.concurrent.locks.ReentrantLock;

/**
 * Closing an XA session discards what it did for a branch that is not prepared: a close asked
 * for while the transaction is in progress therefore waits for its end.
 */
final class DeferredClose {

    private final ReentrantLock lock = new ReentrantLock();
    private final Runnable close;
    private int transactions;
    private boolean asked;

    DeferredClose(Runnable close) {
        this.close = close;
    }

    boolean asked() {
        lock.lock();
        try {
            return asked;
        } finally {
            lock.unlock();
        }
    }

    /** A transaction now depends on what is to be closed. */
    void hold() {
        lock.lock();
        try {
            transactions++;
        } finally {
            lock.unlock();
        }
    }

    /** That transaction has completed. */
    void release() {
        boolean now;
        lock.lock();
        try {
            now = --transactions == 0 && asked;
        } finally {
            lock.unlock();
        }
        if (now) {
            try {
                close.run();
            } catch (RuntimeException e) {
                System.getLogger(DeferredClose.class.getName())
                        .log(System.Logger.Level.WARNING, "a close after the transaction failed", e);
            }
        }
    }

    /**
     * The application closes: now, or when the last transaction completes. A close made now that
     * fails is thrown to the caller, and may be asked for again.
     */
    void ask() {
        boolean now;
        lock.lock();
        try {
            now = !asked && transactions == 0;
            asked = true;
        } finally {
            lock.unlock();
        }
        if (now) {
            try {
                close.run();
            } catch (RuntimeException e) {
                refused();
                throw e;
            }
        }
    }

    private void refused() {
        lock.lock();
        try {
            asked = false;
        } finally {
            lock.unlock();
        }
    }
}
