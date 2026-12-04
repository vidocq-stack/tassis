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

import jakarta.jms.JMSConsumer;
import jakarta.jms.JMSContext;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import java.util.ArrayList;
import java.util.List;
import org.apache.activemq.artemis.api.core.SimpleString;
import org.apache.activemq.artemis.core.config.impl.ConfigurationImpl;
import org.apache.activemq.artemis.core.server.Queue;
import org.apache.activemq.artemis.core.server.embedded.EmbeddedActiveMQ;
import org.apache.qpid.jms.JmsConnectionFactory;

/**
 * An embedded Artemis, and what a test looks at on it without going through the proxy: the
 * count of a queue by the API of the broker, and its content with Apache Qpid JMS.
 */
final class ArtemisBroker implements AutoCloseable {

    final EmbeddedActiveMQ embedded = new EmbeddedActiveMQ();
    private final int port;

    ArtemisBroker(int port, ConfigurationImpl configuration) {
        this.port = port;
        embedded.setConfiguration(configuration);
    }

    static ConfigurationImpl inMemory(String... acceptors) throws Exception {
        ConfigurationImpl configuration = new ConfigurationImpl();
        configuration.setPersistenceEnabled(false);
        configuration.setSecurityEnabled(false);
        configuration.setJMXManagementEnabled(false);
        for (int i = 0; i < acceptors.length; i++) {
            configuration.addAcceptorConfiguration("amqp" + i, acceptors[i]);
        }
        return configuration;
    }

    static String acceptor(int port, String parameters) {
        return "tcp://127.0.0.1:" + port + "?protocols=AMQP" + parameters;
    }

    ArtemisBroker start() throws Exception {
        embedded.start();
        return this;
    }

    @Override
    public void close() throws Exception {
        embedded.stop();
    }

    /** The messages a queue holds, those delivered and not settled included; 0 if there is none. */
    long count(String queue) {
        Queue found = embedded.getActiveMQServer().locateQueue(SimpleString.of(queue));
        return found == null ? 0 : found.getMessageCount();
    }

    /** Waits until a queue holds so many messages. */
    boolean awaitCount(String queue, long expected, long millis) throws InterruptedException {
        long deadline = System.nanoTime() + millis * 1_000_000;
        while (count(queue) != expected && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        return count(queue) == expected;
    }

    /** Takes everything a queue holds, by a direct connection of Apache Qpid JMS. */
    List<Message> drain(String queue) throws JMSException {
        List<Message> messages = new ArrayList<>();
        try (JMSContext direct = new JmsConnectionFactory("amqp://127.0.0.1:" + port).createContext()) {
            JMSConsumer consumer = direct.createConsumer(direct.createQueue(queue));
            for (Message message = consumer.receive(1_000); message != null; message = consumer.receive(500)) {
                messages.add(message);
            }
        }
        return messages;
    }

    /** The bodies of what a queue holds, in the order a consumer gets them. */
    List<String> bodies(String queue) throws JMSException {
        List<String> bodies = new ArrayList<>();
        for (Message message : drain(queue)) {
            bodies.add(message.getBody(String.class));
        }
        return bodies;
    }
}
