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
package io.vidocq.tassis.examples;

import io.vidocq.tassis.core.TassisConnectionFactory;
import jakarta.jms.JMSException;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.Queue;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;
import jakarta.jms.XAConnection;
import jakarta.jms.XASession;
import javax.transaction.xa.XAException;
import javax.transaction.xa.XAResource;
import javax.transaction.xa.Xid;

/**
 * Sends a message in a distributed transaction, playing the transaction manager by hand: the
 * message is on its queue once the transaction is committed, in two phases, and not before.
 */
public final class DistributedHello {

    private DistributedHello() {
    }

    public static void main() throws JMSException, XAException {
        System.out.println(sendInATransaction(new TassisConnectionFactory()));
    }

    static String sendInATransaction(TassisConnectionFactory factory) throws JMSException, XAException {
        try (XAConnection connection = factory.createXAConnection();
                XASession session = connection.createXASession()) {
            connection.start();
            Queue queue = session.createQueue("orders");
            XAResource resource = session.getXAResource();
            Xid transaction = new Branch();

            // What a transaction manager does around the work of the application.
            resource.start(transaction, XAResource.TMNOFLAGS);
            try (MessageProducer producer = session.createProducer(queue)) {
                producer.send(session.createTextMessage("hello"));
            }
            resource.end(transaction, XAResource.TMSUCCESS);

            resource.prepare(transaction);
            String before = receive(connection, queue);
            resource.commit(transaction, false);
            String after = receive(connection, queue);

            return before + ", then " + after;
        }
    }

    /** What is on the queue, read by a session of its own that takes no part in the transaction. */
    private static String receive(XAConnection connection, Queue queue) throws JMSException {
        try (Session reader = connection.createSession();
                MessageConsumer consumer = reader.createConsumer(queue)) {
            TextMessage message = (TextMessage) consumer.receive(200);
            return message == null ? "nothing" : message.getText();
        }
    }

    /** The name a transaction manager gives a branch of a transaction. */
    private static final class Branch implements Xid {

        @Override
        public int getFormatId() {
            return 1;
        }

        @Override
        public byte[] getGlobalTransactionId() {
            return new byte[] {1};
        }

        @Override
        public byte[] getBranchQualifier() {
            return new byte[] {1};
        }
    }
}
