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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.vidocq.tassis.cdi.TassisCdi;
import io.vidocq.tassis.core.TassisConnectionFactory;
import io.vidocq.tassis.jta.app.Orders;
import io.vidocq.tassis.jta.app.Transactions;
import io.vidocq.vauban.core.container.VaubanContainer;
import jakarta.jms.IllegalStateRuntimeException;
import jakarta.jms.JMSContext;
import jakarta.jms.TemporaryQueue;
import jakarta.transaction.TransactionManager;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** An injected context inside a Jakarta Transaction (§12.4.4). */
class InjectedContextTransactionTest {

    private final TransactionManager transactions = Transactions.MANAGER;
    private final String broker = "jta-cdi-" + UUID.randomUUID();
    private VaubanContainer container;
    private Orders orders;

    @BeforeEach
    void start() {
        System.setProperty("tassis.broker", broker);
        var builder = VaubanContainer.builder();
        TassisCdi.BEANS.forEach(builder::addBeanClass);
        TassisJtaCdi.BEANS.forEach(builder::addBeanClass);
        builder.addBeanClass(Orders.class);
        builder.addBeanClass(Transactions.class);
        container = builder.build();
        orders = container.select(Orders.class);
    }

    @AfterEach
    void stop() throws Exception {
        if (transactions.getTransaction() != null) {
            transactions.rollback();
        }
        container.close();
        System.clearProperty("tassis.broker");
    }

    private String received() {
        try (JMSContext outside = new TassisConnectionFactory(broker).createContext()) {
            return outside.createConsumer(outside.createQueue("orders")).receiveBody(String.class, 200);
        }
    }

    private void send(String text) {
        orders.context.createProducer().send(orders.context.createQueue("orders"), text);
    }

    @Test
    void aSendWaitsForTheCommitAndNeedsNoRequest() throws Exception {
        transactions.begin();
        send("one");
        assertNull(received());

        transactions.commit();

        assertEquals("one", received());
    }

    @Test
    void aRollbackDropsTheSend() throws Exception {
        transactions.begin();
        send("dropped");

        transactions.rollback();

        assertNull(received());
    }

    @Test
    void oneContextPerTransactionWhateverTheSessionMode() throws Exception {
        transactions.begin();
        TemporaryQueue temporary = orders.context.createTemporaryQueue();
        // Only the connection that created a temporary queue may consume from it.
        orders.clientAcknowledged.createConsumer(temporary).close();
        assertEquals(JMSContext.SESSION_TRANSACTED, orders.clientAcknowledged.getSessionMode());
        assertThrows(IllegalStateRuntimeException.class, orders.context::commit);
        transactions.commit();
    }

    @Test
    void theTransactionAndTheRequestHaveContextsOfTheirOwn() {
        AtomicReference<Integer> inside = new AtomicReference<>();
        AtomicReference<Integer> outside = new AtomicReference<>();

        container.requestContext().runInScope(() -> {
            outside.set(orders.context.getSessionMode());
            try {
                transactions.begin();
                inside.set(orders.context.getSessionMode());
                transactions.commit();
            } catch (Exception e) {
                throw new AssertionError(e);
            }
            send("at once");
            assertEquals("at once", received());
        });

        assertEquals(JMSContext.AUTO_ACKNOWLEDGE, outside.get());
        assertEquals(JMSContext.SESSION_TRANSACTED, inside.get());
    }
}
