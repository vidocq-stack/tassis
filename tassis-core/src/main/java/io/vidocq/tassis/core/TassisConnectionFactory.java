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
package io.vidocq.tassis.core;

import io.vidocq.tassis.core.internal.broker.BrokerConnection;
import io.vidocq.tassis.core.internal.broker.Transports;
import io.vidocq.tassis.core.internal.client.Domain;
import io.vidocq.tassis.core.internal.client.TassisConnection;
import io.vidocq.tassis.core.internal.client.TassisContext;
import io.vidocq.tassis.core.internal.client.TassisXAConnection;
import io.vidocq.tassis.core.internal.client.TassisXAContext;
import io.vidocq.tassis.core.internal.pool.ConnectionSource;
import io.vidocq.tassis.core.internal.settings.Settings;
import jakarta.jms.Connection;
import jakarta.jms.ConnectionFactory;
import jakarta.jms.InvalidClientIDException;
import jakarta.jms.InvalidClientIDRuntimeException;
import jakarta.jms.JMSContext;
import jakarta.jms.JMSException;
import jakarta.jms.JMSRuntimeException;
import jakarta.jms.JMSSecurityException;
import jakarta.jms.JMSSecurityRuntimeException;
import jakarta.jms.QueueConnection;
import jakarta.jms.QueueConnectionFactory;
import jakarta.jms.TopicConnection;
import jakarta.jms.TopicConnectionFactory;
import jakarta.jms.XAConnection;
import jakarta.jms.XAJMSContext;
import jakarta.jms.XAQueueConnection;
import jakarta.jms.XAQueueConnectionFactory;
import jakarta.jms.XATopicConnection;
import jakarta.jms.XATopicConnectionFactory;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import javax.net.ssl.SSLContext;

/**
 * The Tassis {@link ConnectionFactory}: the administered object a client uses to
 * reach an in-VM broker (Jakarta Messaging 3.1 §5.3). A Java SE client
 * instantiates it directly; no JNDI lookup is involved.
 *
 * <p>A broker is identified by its name within the JVM: factories created with
 * the same name connect to the same broker, which is created on first use.
 *
 * <p>A factory is configured in code, with the constructors and the {@code with...} methods, or
 * from outside the application: settings by key ({@link #from(Map)}, {@link #from(Properties)},
 * {@link #named(String, Map)}) or a connection URL ({@link #fromUrl(String)}).
 *
 * <table>
 * <caption>Settings</caption>
 * <tr><th>Key</th><th>URL</th><th>Default</th><th>Meaning</th></tr>
 * <tr><td>{@code tassis.url}</td><td></td><td></td><td>a connection URL holding the settings
 * below; a setting given by its own key overrides it</td></tr>
 * <tr><td>{@code tassis.broker}</td><td>{@code tassis:vm:<broker>}</td><td>{@code default}</td>
 * <td>the name of the in-VM broker</td></tr>
 * <tr><td>{@code tassis.server}</td><td>{@code tassis:amqp://<host>[:<port>]}</td><td>none</td>
 * <td>a broker of the network, opened by a {@code TassisServer}, as {@code amqp://<host>[:<port>]}
 * (port 5672 unless told otherwise) or, encrypted with TLS, {@code amqps://<host>[:<port>]} (port
 * 5671); needs the module {@code io.vidocq.tassis.amqp}. Without
 * it, the broker is the in-VM one</td></tr>
 * <tr><td>{@code tassis.clientId}</td><td>{@code clientId}</td><td>none</td>
 * <td>the client identifier of the connections (§6.1.2)</td></tr>
 * <tr><td>{@code tassis.listener.maxDeliveries}</td><td>{@code listener.maxDeliveries}</td>
 * <td>10</td><td>deliveries of a message to a listener that keeps failing before the message
 * is dropped (§8.7)</td></tr>
 * <tr><td>{@code tassis.prefetch}</td><td>{@code prefetch}</td><td>1</td><td>messages a consumer
 * has a broker of the network send it ahead of the application asking for them; 1 is one at a
 * time, asked for when the application asks. See {@link #withPrefetch(int)}</td></tr>
 * <tr><td>{@code tassis.pool.enabled}</td><td>{@code pool.enabled}</td><td>{@code true}</td>
 * <td>whether the CDI integration pools the connections of this factory to a broker of the
 * network</td></tr>
 * <tr><td>{@code tassis.pool.maxSize}</td><td>{@code pool.maxSize}</td><td>10</td>
 * <td>connections a pool opens at most</td></tr>
 * <tr><td>{@code tassis.pool.acquireTimeout}</td><td>{@code pool.acquireTimeout}</td>
 * <td>{@code PT5S}</td><td>how long a borrower waits when all are lent</td></tr>
 * <tr><td>{@code tassis.pool.idleTimeout}</td><td>{@code pool.idleTimeout}</td>
 * <td>{@code PT10M}</td><td>how long a connection nobody uses is kept; {@code PT0S} for ever</td></tr>
 * <tr><td>{@code tassis.pool.maxLifetime}</td><td>{@code pool.maxLifetime}</td>
 * <td>{@code PT30M}</td><td>how long a connection is kept at all; {@code PT0S} for ever</td></tr>
 * <tr><td>{@code tassis.pool.leakThreshold}</td><td>{@code pool.leakThreshold}</td>
 * <td>{@code PT0S}</td><td>how long a connection may be lent before it is reported in the log;
 * {@code PT0S} for never</td></tr>
 * </table>
 *
 * <p>The settings {@code tassis.pool.*} are those a pool built over the factory starts from
 * ({@code TassisConnectionPool} in the module {@code io.vidocq.tassis.pool}); a factory alone
 * makes no use of them. Their durations are written as ISO-8601.
 *
 * <p>The user name and the password a connection is created with are checked by the broker
 * once users are declared on it, with {@link TassisBroker}; until then any are accepted
 * (§6.1.1 leaves authentication to the provider).
 *
 * <p>The factory is also the one of distributed transactions (chapter 11), for a broker of
 * this JVM: {@link #createXAConnection()} and {@link #createXAContext()} give a connection
 * and a context whose sessions take part in the transactions of a transaction manager, through
 * their {@code XAResource}. A broker of the network has none, and the factory of one refuses.
 * The broker holds a prepared transaction in memory, like its messages: it does not survive
 * the JVM.
 */
public final class TassisConnectionFactory
        implements ConnectionFactory, QueueConnectionFactory, TopicConnectionFactory,
        XAQueueConnectionFactory, XATopicConnectionFactory {

    /** Name of the broker the no-argument constructor connects to. */
    public static final String DEFAULT_BROKER = Settings.DEFAULT_BROKER;

    static {
        // A pool opens the connections itself, with what this factory would open them with: its
        // URL says all of it but the TLS context.
        ConnectionSource.register(factory -> factory.tls);
    }

    private final Settings settings;
    // Whom to trust on an encrypted connection; null for what the JVM trusts by default.
    private final SSLContext tls;

    public TassisConnectionFactory() {
        this(Settings.DEFAULTS);
    }

    public TassisConnectionFactory(String brokerName) {
        this(Settings.DEFAULTS.withBroker(Objects.requireNonNull(brokerName, "brokerName")));
    }

    private TassisConnectionFactory(Settings settings) {
        this(settings, null);
    }

    private TassisConnectionFactory(Settings settings, SSLContext tls) {
        this.settings = settings;
        this.tls = tls;
    }

    /**
     * Returns a factory configured by the settings whose key starts with {@code tassis.}; the
     * other entries are ignored.
     *
     * @throws IllegalArgumentException if a {@code tassis.} key is unknown or its value invalid
     */
    public static TassisConnectionFactory from(Map<String, String> settings) {
        return new TassisConnectionFactory(Settings.from(settings, null));
    }

    /**
     * Like {@link #from(Map)}, for properties: those of a file, or the system properties, as in
     * {@code TassisConnectionFactory.from(System.getProperties())}.
     */
    public static TassisConnectionFactory from(Properties properties) {
        return new TassisConnectionFactory(Settings.from(strings(properties), null));
    }

    /**
     * Returns the factory of that name: its settings are the keys
     * {@code tassis.factory.<name>.<key>}, completed by the settings that carry no name.
     *
     * @throws IllegalArgumentException if the name is empty, or a key unknown or its value invalid
     */
    public static TassisConnectionFactory named(String name, Map<String, String> settings) {
        return new TassisConnectionFactory(Settings.from(settings, Objects.requireNonNull(name, "name")));
    }

    /** Like {@link #named(String, Map)}, for properties. */
    public static TassisConnectionFactory named(String name, Properties properties) {
        return new TassisConnectionFactory(Settings.from(strings(properties), Objects.requireNonNull(name, "name")));
    }

    /**
     * Returns a factory configured by a connection URL: {@code tassis:vm:<broker>} for a broker of
     * this JVM or {@code tassis:amqp://<host>[:<port>]} for one of the network, followed by
     * {@code [?clientId=...&listener.maxDeliveries=...&pool.maxSize=...]}, values percent-encoded.
     *
     * @throws IllegalArgumentException if the URL is not one, or names an unknown parameter
     */
    public static TassisConnectionFactory fromUrl(String url) {
        return new TassisConnectionFactory(Settings.fromUrl(url));
    }

    private static Map<String, String> strings(Properties properties) {
        Map<String, String> strings = new LinkedHashMap<>();
        for (String name : properties.stringPropertyNames()) {
            strings.put(name, properties.getProperty(name));
        }
        return strings;
    }

    /**
     * Returns a factory for the same broker whose connections are created with this client
     * identifier, the preferred way to assign one (§6.1.2). Such a connection rejects
     * {@code setClientID}, and only one of them can be open at a time.
     */
    public TassisConnectionFactory withClientID(String clientId) {
        return new TassisConnectionFactory(settings.withClientId(Objects.requireNonNull(clientId, "clientId")), tls);
    }

    /**
     * Returns a factory for the same broker whose sessions deliver a message at most this many
     * times to a listener that keeps failing, then drop it (§8.7 leaves the number to the
     * provider). The default is 10.
     */
    public TassisConnectionFactory withMaxListenerDeliveries(int maximum) {
        return new TassisConnectionFactory(settings.withMaxListenerDeliveries(maximum), tls);
    }

    /**
     * Returns a factory for the same broker whose consumers have a broker of the network send
     * them up to this many messages ahead of the application asking for them, which spares an
     * exchange with the broker for each message. The default is 1: a message is asked for when
     * the application asks for one, and a message nobody asked for stays with the broker.
     *
     * <p>The price of more: a message a consumer holds is not there for another consumer of the
     * same queue or shared subscription, however idle the first. It goes back to the broker
     * when the consumer closes, its connection stops, or its session recovers or rolls back.
     * The broker of the JVM has no exchange to spare and ignores this.
     *
     * @throws IllegalArgumentException if the number is less than 1
     */
    public TassisConnectionFactory withPrefetch(int messages) {
        return new TassisConnectionFactory(settings.withPrefetch(messages), tls);
    }

    /**
     * Returns a factory for the same broker whose encrypted connections ({@code tassis:amqps://})
     * are made with this context: it says which certificates to trust. Without one, a factory
     * trusts what the JVM trusts ({@link SSLContext#getDefault()}), which the system properties
     * {@code javax.net.ssl.trustStore} and the like configure. The name of the host is checked
     * against the certificate of the broker in every case.
     *
     * <p>The context is no part of {@link #toUrl()}: it is not a string.
     */
    public TassisConnectionFactory withSslContext(SSLContext context) {
        return new TassisConnectionFactory(settings, Objects.requireNonNull(context, "context"));
    }

    /** The connection URL of this factory: {@link #fromUrl(String)} gives an equivalent factory. */
    public String toUrl() {
        return settings.toUrl();
    }

    @Override
    public String toString() {
        return toUrl();
    }

    /**
     * @param userName the user name the connection is created with, or {@code null} for none
     * @throws JMSSecurityException if the broker rejects the credentials (§6.1.1, §10.3)
     */
    private TassisConnection connect(Domain domain, String userName, String password) throws JMSException {
        BrokerConnection link = Transports.connect(settings, tls, userName, password);
        try {
            return new TassisConnection(link, domain, settings.clientId(), settings.maxListenerDeliveries());
        } catch (JMSException | RuntimeException e) {
            // The client identifier of the factory was refused: nothing must stay open.
            link.close();
            throw e;
        }
    }

    @Override
    public Connection createConnection() throws JMSException {
        return connect(Domain.UNIFIED, null, null);
    }

    @Override
    public Connection createConnection(String userName, String password) throws JMSException {
        return connect(Domain.UNIFIED, userName, password);
    }

    @Override
    public QueueConnection createQueueConnection() throws JMSException {
        return connect(Domain.QUEUE, null, null);
    }

    @Override
    public QueueConnection createQueueConnection(String userName, String password) throws JMSException {
        return connect(Domain.QUEUE, userName, password);
    }

    @Override
    public TopicConnection createTopicConnection() throws JMSException {
        return connect(Domain.TOPIC, null, null);
    }

    @Override
    public TopicConnection createTopicConnection(String userName, String password) throws JMSException {
        return connect(Domain.TOPIC, userName, password);
    }

    // ---- simplified API ---------------------------------------------------

    private JMSContext context(String userName, String password, int sessionMode) {
        TassisContext.checkSessionMode(sessionMode);
        try {
            return new TassisContext(connect(Domain.UNIFIED, userName, password), sessionMode);
        } catch (JMSException e) {
            throw unchecked(e);
        }
    }

    private static JMSRuntimeException unchecked(JMSException e) {
        String reason = e.getMessage();
        String code = e.getErrorCode();
        return switch (e) {
            case InvalidClientIDException x -> new InvalidClientIDRuntimeException(reason, code, e);
            case JMSSecurityException x -> new JMSSecurityRuntimeException(reason, code, e);
            default -> new JMSRuntimeException(reason, code, e);
        };
    }

    @Override
    public JMSContext createContext() {
        return context(null, null, JMSContext.AUTO_ACKNOWLEDGE);
    }

    @Override
    public JMSContext createContext(String userName, String password) {
        return context(userName, password, JMSContext.AUTO_ACKNOWLEDGE);
    }

    @Override
    public JMSContext createContext(String userName, String password, int sessionMode) {
        return context(userName, password, sessionMode);
    }

    @Override
    public JMSContext createContext(int sessionMode) {
        return context(null, null, sessionMode);
    }

    // ---- distributed transactions (chapter 11) -----------------------------

    private TassisXAConnection connectXA(Domain domain, String userName, String password) throws JMSException {
        if (settings.serverTransport() != null) {
            throw new JMSException("distributed transactions are for a broker of this JVM: " + settings.server()
                    + " is a broker of the network, and AMQP 1.0 leaves them unspecified");
        }
        BrokerConnection link = Transports.connect(settings, tls, userName, password);
        try {
            return new TassisXAConnection(link, domain, settings.clientId(), settings.maxListenerDeliveries());
        } catch (JMSException | RuntimeException e) {
            link.close();
            throw e;
        }
    }

    @Override
    public XAConnection createXAConnection() throws JMSException {
        return connectXA(Domain.UNIFIED, null, null);
    }

    @Override
    public XAConnection createXAConnection(String userName, String password) throws JMSException {
        return connectXA(Domain.UNIFIED, userName, password);
    }

    @Override
    public XAQueueConnection createXAQueueConnection() throws JMSException {
        return connectXA(Domain.QUEUE, null, null);
    }

    @Override
    public XAQueueConnection createXAQueueConnection(String userName, String password) throws JMSException {
        return connectXA(Domain.QUEUE, userName, password);
    }

    @Override
    public XATopicConnection createXATopicConnection() throws JMSException {
        return connectXA(Domain.TOPIC, null, null);
    }

    @Override
    public XATopicConnection createXATopicConnection(String userName, String password) throws JMSException {
        return connectXA(Domain.TOPIC, userName, password);
    }

    @Override
    public XAJMSContext createXAContext() {
        return createXAContext(null, null);
    }

    @Override
    public XAJMSContext createXAContext(String userName, String password) {
        try {
            return new TassisXAContext(connectXA(Domain.UNIFIED, userName, password));
        } catch (JMSException e) {
            throw unchecked(e);
        }
    }
}
