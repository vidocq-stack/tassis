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

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * A TCP proxy between a client and a broker that can hurt the connection: cut it, freeze one
 * direction without closing it, delay it and split it. It never reads what it carries as a
 * protocol, so it works over TLS too; in clear, a trigger may wait for given octets.
 *
 * <p>A fault applies to every connection through the proxy, those to come included, until
 * {@link #heal()}.
 */
final class FaultProxy implements AutoCloseable {

    /** One way through the proxy. */
    enum Way {
        TO_BROKER, TO_CLIENT
    }

    private static final class State {
        boolean held;
        long delayMillis;
        int chunk = Integer.MAX_VALUE;
        /** Octets read and held back. */
        long waiting;
        long forwarded;
        byte[] pattern;
        Runnable action;
    }

    private final ServerSocket listener;
    private final int brokerPort;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition changed = lock.newCondition();
    private final State toBroker = new State();
    private final State toClient = new State();
    private final List<Socket> sockets = new ArrayList<>();
    private int generation;

    FaultProxy(int brokerPort) {
        this.brokerPort = brokerPort;
        try {
            listener = new ServerSocket(0, 64, InetAddress.getLoopbackAddress());
        } catch (IOException e) {
            throw new IllegalStateException("no port for the proxy", e);
        }
        Thread.ofVirtual().name("fault-proxy-accept").start(this::accept);
    }

    int port() {
        return listener.getLocalPort();
    }

    /** Stops forwarding one way, without closing anything. */
    void freeze(Way way) {
        set(way, state -> state.held = true);
    }

    void freeze() {
        freeze(Way.TO_BROKER);
        freeze(Way.TO_CLIENT);
    }

    /** Waits so long before forwarding each piece one way. */
    void delay(Way way, long millis) {
        set(way, state -> state.delayMillis = millis);
    }

    /** Forwards one way in pieces of that many octets. */
    void split(Way way, int octets) {
        set(way, state -> state.chunk = octets);
    }

    /** Forwards again, without delay or splitting; what was held goes first. */
    void heal() {
        for (Way way : Way.values()) {
            set(way, state -> {
                state.held = false;
                state.delayMillis = 0;
                state.chunk = Integer.MAX_VALUE;
                state.pattern = null;
            });
        }
    }

    /**
     * Runs an action once, in clear only: when a piece going that way holds the pattern,
     * before the piece is forwarded.
     */
    void when(Way way, byte[] pattern, Runnable action) {
        byte[] copy = pattern.clone();
        set(way, state -> {
            state.pattern = copy;
            state.action = action;
        });
    }

    /** Waits until something is held back one way: what was sent has reached the proxy. */
    boolean awaitHeld(Way way, long millis) {
        long remaining = TimeUnit.MILLISECONDS.toNanos(millis);
        lock.lock();
        try {
            while (state(way).waiting == 0 && remaining > 0) {
                remaining = changed.awaitNanos(remaining);
            }
            return state(way).waiting > 0;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } finally {
            lock.unlock();
        }
    }

    long forwarded(Way way) {
        lock.lock();
        try {
            return state(way).forwarded;
        } finally {
            lock.unlock();
        }
    }

    /** Closes every connection, losing what is held; new ones are accepted and forwarded. */
    void cut() {
        end(false);
    }

    /** Like {@link #cut()}, with a TCP reset instead of an orderly end. */
    void reset() {
        end(true);
    }

    @Override
    public void close() {
        try {
            listener.close();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
        end(false);
    }

    private void end(boolean reset) {
        List<Socket> ending;
        lock.lock();
        try {
            generation++;
            ending = new ArrayList<>(sockets);
            sockets.clear();
            for (State state : List.of(toBroker, toClient)) {
                state.held = false;
                state.waiting = 0;
                state.pattern = null;
            }
            changed.signalAll();
        } finally {
            lock.unlock();
        }
        for (Socket socket : ending) {
            try {
                if (reset) {
                    socket.setSoLinger(true, 0);
                }
                socket.close();
            } catch (IOException ignored) {
                // already gone
            }
        }
    }

    private State state(Way way) {
        return way == Way.TO_BROKER ? toBroker : toClient;
    }

    private void set(Way way, java.util.function.Consumer<State> change) {
        lock.lock();
        try {
            change.accept(state(way));
            changed.signalAll();
        } finally {
            lock.unlock();
        }
    }

    private void accept() {
        while (!listener.isClosed()) {
            Socket client = null;
            try {
                client = listener.accept();
                Socket broker = new Socket();
                broker.connect(new InetSocketAddress(InetAddress.getLoopbackAddress(), brokerPort), 5_000);
                client.setTcpNoDelay(true);
                broker.setTcpNoDelay(true);
                int mine;
                lock.lock();
                try {
                    sockets.add(client);
                    sockets.add(broker);
                    mine = generation;
                } finally {
                    lock.unlock();
                }
                pump(client, broker, Way.TO_BROKER, mine);
                pump(broker, client, Way.TO_CLIENT, mine);
            } catch (IOException e) {
                // The broker is not there, or the proxy is closing: the client is turned away.
                try {
                    if (client != null) {
                        client.close();
                    }
                } catch (IOException ignored) {
                    // already gone
                }
            }
        }
    }

    private void pump(Socket from, Socket to, Way way, int mine) {
        Thread.ofVirtual().name("fault-proxy-" + way).start(() -> {
            byte[] buffer = new byte[64 * 1024];
            try {
                InputStream in = from.getInputStream();
                OutputStream out = to.getOutputStream();
                try {
                    for (int read = in.read(buffer); read >= 0; read = in.read(buffer)) {
                        forward(out, buffer, read, way, mine);
                    }
                } finally {
                    // An end is passed on, but not through a freeze.
                    awaitThaw(way, mine);
                    to.close();
                }
            } catch (IOException e) {
                // One end is gone, or the proxy cut both.
            }
        });
    }

    private void awaitThaw(Way way, int mine) {
        lock.lock();
        try {
            while (state(way).held && mine == generation) {
                changed.awaitUninterruptibly();
            }
        } finally {
            lock.unlock();
        }
    }

    private void forward(OutputStream out, byte[] buffer, int length, Way way, int mine) throws IOException {
        State state = state(way);
        Runnable triggered = null;
        lock.lock();
        try {
            if (state.pattern != null && contains(buffer, length, state.pattern)) {
                state.pattern = null;
                triggered = state.action;
            }
        } finally {
            lock.unlock();
        }
        if (triggered != null) {
            triggered.run();
        }
        int done = 0;
        while (done < length) {
            int piece;
            long delay;
            lock.lock();
            try {
                if (state.held && mine == generation) {
                    int held = length - done;
                    state.waiting += held;
                    changed.signalAll();
                    awaitThaw(way, mine);
                    state.waiting = Math.max(0, state.waiting - held);
                }
                if (mine != generation) {
                    throw new IOException("cut");
                }
                piece = Math.min(state.chunk, length - done);
                delay = state.delayMillis;
            } finally {
                lock.unlock();
            }
            if (delay > 0) {
                try {
                    Thread.sleep(delay);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                }
            }
            out.write(buffer, done, piece);
            out.flush();
            done += piece;
            lock.lock();
            try {
                state.forwarded += piece;
            } finally {
                lock.unlock();
            }
        }
    }

    private static boolean contains(byte[] buffer, int length, byte[] pattern) {
        for (int from = 0; from + pattern.length <= length; from++) {
            if (java.util.Arrays.equals(buffer, from, from + pattern.length, pattern, 0, pattern.length)) {
                return true;
            }
        }
        return false;
    }
}
