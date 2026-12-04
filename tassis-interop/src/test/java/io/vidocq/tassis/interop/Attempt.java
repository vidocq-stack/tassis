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
package io.vidocq.tassis.interop;

import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** A call that may block, made on a thread of its own, so that a test can bound it. */
final class Attempt {

    private final CompletableFuture<Object> result = new CompletableFuture<>();
    private final long started = System.nanoTime();
    private volatile long ended;

    @FunctionalInterface
    interface Action {
        void run() throws Exception;
    }

    static Attempt of(Callable<?> call) {
        Attempt attempt = new Attempt();
        Thread.ofVirtual().start(() -> {
            try {
                Object value = call.call();
                attempt.ended = System.nanoTime();
                attempt.result.complete(value);
            } catch (Throwable failure) {
                attempt.ended = System.nanoTime();
                attempt.result.completeExceptionally(failure);
            }
        });
        return attempt;
    }

    static Attempt to(Action action) {
        return of(() -> {
            action.run();
            return null;
        });
    }

    /** Whether the call is over within that time, however it ended. */
    boolean endsWithin(long millis) {
        try {
            result.get(millis, TimeUnit.MILLISECONDS);
            return true;
        } catch (ExecutionException e) {
            return true;
        } catch (TimeoutException e) {
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /** What the call threw, or {@code null} if it returned. Only once it is over. */
    Throwable failure() {
        if (!result.isDone()) {
            throw new IllegalStateException("not over");
        }
        return result.isCompletedExceptionally() ? result.exceptionNow() : null;
    }

    Object value() {
        return result.resultNow();
    }

    long millis() {
        return TimeUnit.NANOSECONDS.toMillis((result.isDone() ? ended : System.nanoTime()) - started);
    }

    /** How the call ended, in words, for a report and for the message of an assertion. */
    String outcome() {
        if (!result.isDone()) {
            return "still blocked after " + millis() + " ms";
        }
        Throwable failure = failure();
        return (failure == null ? "returned " + value() : "threw " + failure.getClass().getName() + ": "
                + failure.getMessage()) + " after " + millis() + " ms";
    }
}
