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

import static org.junit.jupiter.api.Assertions.assertNull;

import io.vidocq.tassis.core.TassisConnectionFactory;
import io.vidocq.tassis.server.TassisServer;
import jakarta.jms.JMSContext;
import jakarta.jms.ObjectMessage;
import jakarta.jms.Queue;
import java.util.UUID;
import org.apache.qpid.jms.JmsConnectionFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** BUG.md T-047. */
@Timeout(20)
class NullObjectInteropTest {

    /** §3.11: an object message may hold null, and Apache Qpid JMS must read it so. */
    @Test
    void qpidReadsAnObjectMessageWithoutAnObject() throws Exception {
        String broker = "null-object-" + UUID.randomUUID();
        try (TassisServer server = TassisServer.forBroker(broker).port(0).start();
                JMSContext sender = new TassisConnectionFactory(broker).createContext();
                JMSContext receiver =
                        new JmsConnectionFactory("amqp://127.0.0.1:" + server.port()).createContext()) {
            Queue queue = sender.createQueue("objects");
            sender.createProducer().send(queue, sender.createObjectMessage());
            ObjectMessage received =
                    (ObjectMessage) receiver.createConsumer(receiver.createQueue("objects")).receive(5_000);

            assertNull(received.getObject());
        }
    }

    /** The same message from a Tassis client of the network, whose own encoding the server reads. */
    @Test
    void qpidReadsAnObjectMessageWithoutAnObjectSentOverTheNetwork() throws Exception {
        String broker = "null-object-" + UUID.randomUUID();
        try (TassisServer server = TassisServer.forBroker(broker).port(0).start();
                JMSContext sender = TassisConnectionFactory.fromUrl("tassis:amqp://127.0.0.1:" + server.port())
                        .createContext();
                JMSContext receiver =
                        new JmsConnectionFactory("amqp://127.0.0.1:" + server.port()).createContext()) {
            sender.createProducer().send(sender.createQueue("objects"), sender.createObjectMessage());
            ObjectMessage received =
                    (ObjectMessage) receiver.createConsumer(receiver.createQueue("objects")).receive(5_000);

            assertNull(received.getObject());
        }
    }

    /** And the other way round: what Qpid JMS writes for null is null to a Tassis client. */
    @Test
    void tassisReadsAnObjectMessageWithoutAnObjectFromQpid() throws Exception {
        String broker = "null-object-" + UUID.randomUUID();
        try (TassisServer server = TassisServer.forBroker(broker).port(0).start();
                JMSContext sender =
                        new JmsConnectionFactory("amqp://127.0.0.1:" + server.port()).createContext();
                JMSContext receiver = new TassisConnectionFactory(broker).createContext()) {
            sender.createProducer().send(sender.createQueue("objects"), sender.createObjectMessage());
            ObjectMessage received =
                    (ObjectMessage) receiver.createConsumer(receiver.createQueue("objects")).receive(5_000);

            assertNull(received.getObject());
        }
    }
}
