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

import io.vidocq.tassis.core.internal.broker.Broker;
import io.vidocq.tassis.server.internal.AmqpConnection;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;

/**
 * Opens a broker of this JVM to the network: clients connect to it with AMQP 1.0.
 *
 * <pre>{@code
 * try (TassisServer server = TassisServer.forBroker("orders").port(5672).start()) {
 *     // AMQP clients reach the broker "orders" at amqp://localhost:5672
 * }
 * }</pre>
 *
 * <p>The broker is the one {@code new TassisConnectionFactory("orders")} connects to in this
 * JVM: clients of the network and clients of the JVM share its queues. Its users are those
 * declared with {@code TassisBroker}: a secured broker asks network clients for a user name
 * and a password too.
 *
 * <p><strong>The connection is not encrypted unless asked</strong>, with
 * {@link Builder#tls(SSLContext)}. Without it a password travels in clear, like the messages.
 * The server listens on the loopback address unless told otherwise with
 * {@link Builder#host(String)}: open it in clear to a network you trust, or not at all.
 *
 * <p>A client of the network has what a client of the JVM has: queues and topics, durable
 * and shared subscriptions, message selectors, temporary destinations, local transactions,
 * queue browsers. Distributed transactions are not carried by AMQP 1.0.
 */
public final class TassisServer implements AutoCloseable {

    /** The port AMQP is registered with, used when none is given. */
    public static final int DEFAULT_PORT = 5672;
    /** The port AMQP over TLS is registered with, used when none is given to a server that encrypts. */
    public static final int DEFAULT_TLS_PORT = 5671;

    private static final System.Logger LOG = System.getLogger(TassisServer.class.getName());

    private static final int DEFAULT_MAX_CONNECTIONS = 256;
    private static final long ACCEPT_RETRY_MILLIS = 100;
    private static final long CLOSE_TIME_OUT_MILLIS = 10_000;

    private final String brokerName;
    private final ServerSocket listener;
    // What encrypts the connections, or null for a server that speaks in clear.
    private final SSLContext tls;
    private final int maxConnections;
    // Whether the last client was turned away, to say it once. Of the thread that accepts only.
    private boolean full;
    private final Set<AmqpConnection> connections = ConcurrentHashMap.newKeySet();
    // The thread that accepts: the one that gives the port back, see close().
    private final Thread acceptor;
    private volatile boolean closed;

    private TassisServer(String brokerName, ServerSocket listener, SSLContext tls, int maxConnections) {
        this.brokerName = brokerName;
        this.listener = listener;
        this.tls = tls;
        this.maxConnections = maxConnections;
        this.acceptor = Thread.ofVirtual().name("tassis-server-" + brokerName).unstarted(this::accept);
    }

    /** Starts describing a server for the broker of that name in this JVM. */
    public static Builder forBroker(String brokerName) {
        Objects.requireNonNull(brokerName, "brokerName");
        if (brokerName.isEmpty()) {
            throw new IllegalArgumentException("a broker name must not be empty");
        }
        return new Builder(brokerName);
    }

    /** What a server is started with. */
    public static final class Builder {

        private final String brokerName;
        private String host;
        // -1: the port of AMQP, with or without TLS
        private int port = -1;
        private SSLContext tls;
        private int maxConnections = DEFAULT_MAX_CONNECTIONS;

        private Builder(String brokerName) {
            this.brokerName = brokerName;
        }

        /**
         * The port to listen on: 5672 by default, 5671 for a server that encrypts, or 0 for any
         * free port, which {@link TassisServer#port()} then tells.
         */
        public Builder port(int newPort) {
            if (newPort < 0 || newPort > 0xFFFF) {
                throw new IllegalArgumentException(newPort + " is not a port");
            }
            port = newPort;
            return this;
        }

        /**
         * The address to listen on. By default the loopback address, which only this machine
         * reaches; {@code "0.0.0.0"} listens on every interface.
         */
        public Builder host(String newHost) {
            host = Objects.requireNonNull(newHost, "host");
            return this;
        }

        /**
         * Encrypts the connections with TLS: the server shows the certificate of this context,
         * and clients connect with {@code amqps} instead of {@code amqp}. The application
         * builds the context, from a key store of its own; the server reads no file. A server
         * either encrypts or does not: clients that speak in clear to it are turned away.
         *
         * <p>The versions of TLS are those the JDK enables by default. Clients are not asked for
         * a certificate: they are who their user name and password say.
         */
        public Builder tls(SSLContext context) {
            tls = Objects.requireNonNull(context, "context");
            return this;
        }

        /**
         * How many connections of clients the server holds at once, 256 by default: it closes
         * at once the ones that arrive beyond. A connection counts from the moment it is
         * accepted, before the client has authenticated, until it has ended.
         *
         * <p>Each may make the server keep a frame of 256 KiB being received, so the heap of
         * the JVM has to be sized with this number.
         *
         * @throws IllegalArgumentException if the number is below 1
         */
        public Builder maxConnections(int newMaxConnections) {
            if (newMaxConnections < 1) {
                throw new IllegalArgumentException(newMaxConnections + " is not a number of connections");
            }
            maxConnections = newMaxConnections;
            return this;
        }

        /**
         * Starts listening.
         *
         * @throws UncheckedIOException if the address cannot be listened on
         */
        public TassisServer start() {
            int listeningPort = port >= 0 ? port : tls == null ? DEFAULT_PORT : DEFAULT_TLS_PORT;
            try {
                InetAddress address = host == null ? InetAddress.getLoopbackAddress() : InetAddress.getByName(host);
                ServerSocket listener = new ServerSocket();
                listener.setReuseAddress(true);
                listener.bind(new InetSocketAddress(address, listeningPort));
                TassisServer server = new TassisServer(brokerName, listener, tls, maxConnections);
                server.acceptor.start();
                return server;
            } catch (IOException e) {
                throw new UncheckedIOException("cannot listen on port " + listeningPort, e);
            }
        }
    }

    /** The port the server listens on. */
    public int port() {
        return listener.getLocalPort();
    }

    /** The name of the broker the server opens to the network. */
    public String brokerName() {
        return brokerName;
    }

    /**
     * The socket a connection is served on: for a server that encrypts, a TLS socket layered on
     * the one that was accepted, which stays within reach to be closed without ceremony. The
     * handshake is not made here but at the first read, by the thread that serves the
     * connection and within the time a client has to open one.
     */
    private Socket encrypted(Socket accepted) throws IOException {
        if (tls == null) {
            return accepted;
        }
        try {
            SSLSocket layered = (SSLSocket) tls.getSocketFactory().createSocket(accepted, null, accepted.getPort(), true);
            layered.setUseClientMode(false);
            return layered;
        } catch (IOException | RuntimeException e) {
            accepted.close();
            throw e;
        }
    }

    /**
     * Sets the socket of a client for what is exchanged on it: frames, small and answered one
     * after the other. They are sent as they are written, not held back until the client has
     * acknowledged the previous one (the algorithm of Nagle), which costs each exchange the tens
     * of milliseconds a client takes to acknowledge. The writer of a connection already sends
     * what it has in one piece.
     *
     * <p>A socket that refuses is served all the same: it is slower, or already lost, which the
     * thread that reads it finds out.
     */
    static Socket prepared(Socket accepted) {
        try {
            accepted.setTcpNoDelay(true);
        } catch (IOException | RuntimeException e) {
            LOG.log(System.Logger.Level.DEBUG, "a socket would not send without delay", e);
        }
        return accepted;
    }

    private void accept() {
        Broker broker = Broker.named(brokerName);
        while (!closed) {
            try {
                Socket accepted = listener.accept();
                if (hasRoom()) {
                    serve(accepted, broker);
                } else {
                    // Before anything is spent on it: no thread, no TLS, no buffer.
                    accepted.close();
                }
            } catch (IOException | RuntimeException e) {
                if (closed) {
                    return;
                }
                // Out of file descriptors, for instance: that passes, and the server must still be
                // listening when it has. Not in a tight loop, though.
                LOG.log(System.Logger.Level.WARNING, "a connection to " + brokerName + " could not be accepted", e);
                try {
                    Thread.sleep(ACCEPT_RETRY_MILLIS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    /** Whether one more client can be served; warns when the server starts turning them away. */
    private boolean hasRoom() {
        // Only the thread that accepts adds connections: there cannot be more than counted here.
        boolean room = connections.size() < maxConnections;
        if (!room && !full) {
            LOG.log(System.Logger.Level.WARNING, "the server of " + brokerName + " holds " + maxConnections
                    + " connections, its maximum: the clients beyond are turned away");
        }
        full = !room;
        return room;
    }

    private void serve(Socket accepted, Broker broker) throws IOException {
        prepared(accepted);
        AmqpConnection connection = new AmqpConnection(encrypted(accepted), accepted, broker, connections::remove);
        connections.add(connection);
        if (closed) {
            // close() may have gone through the connections before this one was among them
            connection.abort();
        }
        connection.start();
    }

    /**
     * Stops listening and ends the connections of the clients. When this returns the port is
     * free: no client connects to it any more, and another server can be started on it. What
     * the clients had not acknowledged is back in its queue; the broker itself, and what it
     * holds, stays.
     *
     * <p>A thread that is interrupted does not wait for the port to be free, nor for the
     * connections to end, and stays interrupted.
     */
    @Override
    public void close() {
        closed = true;
        try {
            listener.close();
        } catch (IOException e) {
            LOG.log(System.Logger.Level.DEBUG, "closing the listener", e);
        }
        awaitAcceptor();
        List<AmqpConnection> ending = List.copyOf(connections);
        for (AmqpConnection connection : ending) {
            connection.abort();
        }
        // Not returned from before the broker has back what the clients held.
        for (AmqpConnection connection : ending) {
            connection.awaitEnd(CLOSE_TIME_OUT_MILLIS);
        }
    }

    /**
     * Waits for the thread that accepts to end, which is when the port is given back. Closing
     * the listener only wakes that thread up: a virtual thread blocked in {@code accept()} is
     * the one that closes the socket it waits on, once it runs again. Until then the system
     * still takes clients in on the port, that thread accepts one more of them on its way out,
     * and nothing else can listen there (BUG.md T-003). A caller that is interrupted, or that
     * waited in vain, is told that the port is not free yet.
     */
    private void awaitAcceptor() {
        try {
            acceptor.join(CLOSE_TIME_OUT_MILLIS);
        } catch (InterruptedException _) {
            Thread.currentThread().interrupt();
        }
        if (acceptor.isAlive()) {
            // Interrupted, or out of time: the port is given back when that thread runs.
            LOG.log(System.Logger.Level.WARNING, "the server of " + brokerName + " is closed, and its port "
                    + listener.getLocalPort() + " is not free yet: the thread that accepts has not ended");
        }
    }
}
