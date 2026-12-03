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
package io.vidocq.tassis.jta.moduleit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.vidocq.mansart.transactions.cdi.MansartTransactionsProducer;
import io.vidocq.mansart.transactions.cdi.TransactionalInterceptor;
import io.vidocq.mansart.transactions.jdbc.JtaDataSource;
import io.vidocq.tassis.cdi.TassisCdi;
import io.vidocq.tassis.core.TassisConnectionFactory;
import io.vidocq.tassis.jta.TassisJtaCdi;
import io.vidocq.vauban.core.container.VaubanContainer;
import jakarta.jms.JMSContext;
import jakarta.transaction.TransactionManager;
import jakarta.transaction.TransactionSynchronizationRegistry;
import jakarta.transaction.UserTransaction;
import java.sql.SQLException;
import java.util.UUID;
import javax.sql.DataSource;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** A message and a database row committed together, and rolled back together (§12.3). */
class OrderAndMessageTest {

    private final String broker = "jta-it-" + UUID.randomUUID();
    private final JdbcDataSource h2 = new JdbcDataSource();
    private VaubanContainer container;
    private OrderBook book;
    private DataSource database;

    @BeforeEach
    void start() throws SQLException {
        System.setProperty("tassis.broker", broker);
        h2.setURL("jdbc:h2:mem:" + broker + ";DB_CLOSE_DELAY=-1");
        try (var connection = h2.getConnection(); var statement = connection.createStatement()) {
            statement.execute("create table orders (id varchar(20))");
        }
        var builder = VaubanContainer.builder();
        TassisCdi.BEANS.forEach(builder::addBeanClass);
        TassisJtaCdi.BEANS.forEach(builder::addBeanClass);
        container = builder.addBeanClass(MansartTransactionsProducer.class)
                .addBeanClass(TransactionalInterceptor.class)
                .addBeanClass(OrderBook.class)
                .build();
        book = container.select(OrderBook.class);
        database = new JtaDataSource(h2, container.select(TransactionManager.class),
                container.select(TransactionSynchronizationRegistry.class));
    }

    @AfterEach
    void stop() {
        container.close();
        System.clearProperty("tassis.broker");
    }

    private int rows() throws SQLException {
        try (var connection = h2.getConnection(); var statement = connection.createStatement();
                var count = statement.executeQuery("select count(*) from orders")) {
            count.next();
            return count.getInt(1);
        }
    }

    private String received() {
        try (JMSContext outside = new TassisConnectionFactory(broker).createContext()) {
            return outside.createConsumer(outside.createQueue("orders")).receiveBody(String.class, 500);
        }
    }

    @Test
    void aTransactionalMethodCommitsBothOrNeither() throws SQLException {
        assertThrows(IllegalStateException.class, () -> book.place(database, "refused", true));
        assertEquals(0, rows());
        assertNull(received());

        book.place(database, "42", false);

        assertEquals(1, rows());
        assertEquals("42", received());
    }

    @Test
    void aUserTransactionCommitsBothOrNeither() throws Exception {
        UserTransaction transaction = container.select(UserTransaction.class);
        transaction.begin();
        book.record(database, "dropped");
        transaction.rollback();
        assertEquals(0, rows());
        assertNull(received());

        transaction.begin();
        book.record(database, "43");
        assertNull(received());
        transaction.commit();

        assertEquals(1, rows());
        assertEquals("43", received());
    }
}
