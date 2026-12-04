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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.vidocq.tassis.core.TassisConnectionFactory;
import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import jakarta.jms.MessageProducer;
import jakarta.jms.Session;
import jakarta.jms.TransactionRolledBackException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.activemq.artemis.core.config.impl.ConfigurationImpl;
import org.apache.activemq.artemis.core.server.JournalType;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * Artemis stopped while clients connect, send and commit, then started again on its journal:
 * every send that returned is there and every commit is all or nothing (§6.2.7, §7.2).
 */
@Timeout(120)
class ArtemisStopTest {

    private static final int PORT = Ports.free();

    @TempDir
    Path data;

    private ArtemisBroker broker() throws Exception {
        ConfigurationImpl configuration = ArtemisBroker.inMemory(ArtemisBroker.acceptor(PORT, ""));
        configuration.setPersistenceEnabled(true);
        configuration.setJournalType(JournalType.NIO);
        configuration.setJournalDirectory(data.resolve("journal").toString());
        configuration.setBindingsDirectory(data.resolve("bindings").toString());
        configuration.setPagingDirectory(data.resolve("paging").toString());
        configuration.setLargeMessagesDirectory(data.resolve("large").toString());
        return new ArtemisBroker(PORT, configuration).start();
    }

    @RepeatedTest(5)
    void whatTheClientsWereToldHoldsAfterTheBrokerStopped() throws Exception {
        TassisConnectionFactory factory = TassisConnectionFactory.fromUrl("tassis:amqp://127.0.0.1:" + PORT);
        Set<String> sent = ConcurrentHashMap.newKeySet();
        Set<String> committed = ConcurrentHashMap.newKeySet();
        Set<String> rolledBack = ConcurrentHashMap.newKeySet();
        Set<String> failures = ConcurrentHashMap.newKeySet();
        List<Attempt> clients = new ArrayList<>();
        ArtemisBroker broker = broker();
        try {
            for (int c = 0; c < 4; c++) {
                int client = c;
                clients.add(Attempt.to(() -> {
                    try (Connection connection = factory.createConnection()) {
                        Session session = connection.createSession();
                        MessageProducer producer = session.createProducer(session.createQueue("stop"));
                        for (int i = 0;; i++) {
                            String body = "s" + client + "-" + i;
                            producer.send(session.createTextMessage(body));
                            sent.add(body);
                        }
                    }
                }));
                clients.add(Attempt.to(() -> {
                    try (Connection connection = factory.createConnection()) {
                        Session session = connection.createSession(Session.SESSION_TRANSACTED);
                        MessageProducer producer = session.createProducer(session.createQueue("stop"));
                        for (int i = 0;; i++) {
                            String pair = "t" + client + "-" + i;
                            producer.send(session.createTextMessage(pair + ":a"));
                            producer.send(session.createTextMessage(pair + ":b"));
                            try {
                                session.commit();
                                committed.add(pair);
                            } catch (TransactionRolledBackException e) {
                                rolledBack.add(pair);
                                throw e;
                            }
                        }
                    }
                }));
                clients.add(Attempt.to(() -> {
                    while (true) {
                        factory.createConnection().close();
                    }
                }));
            }
            Thread.sleep(700);
        } finally {
            broker.close();
        }
        for (Attempt client : clients) {
            assertTrue(client.endsWithin(15_000), client.outcome());
            Throwable failure = client.failure();
            failures.add(failure.getClass().getName());
            assertTrue(failure instanceof JMSException, client.outcome());
        }

        Set<String> found = new HashSet<>();
        try (ArtemisBroker again = broker()) {
            found.addAll(again.bodies("stop"));
        }
        Set<String> lost = new HashSet<>(sent);
        lost.removeAll(found);
        Set<String> halves = new HashSet<>();
        committed.forEach(pair -> {
            if (!found.contains(pair + ":a") || !found.contains(pair + ":b")) {
                lost.add(pair);
            }
        });
        found.stream().filter(body -> body.startsWith("t")).map(body -> body.substring(0, body.indexOf(':')))
                .filter(pair -> found.contains(pair + ":a") != found.contains(pair + ":b")).forEach(halves::add);
        List<String> lied = rolledBack.stream().filter(pair -> found.contains(pair + ":a")).toList();
        System.out.println("OBSERVED broker stop: sent " + sent.size() + ", committed " + committed.size()
                + ", reported rolled back " + rolledBack.size() + " of which present " + lied.size()
                + ", lost " + lost.size() + ", half commits " + halves.size() + ", failures " + failures);

        assertEquals(Set.of(), lost);
        assertEquals(Set.of(), halves);
        assertEquals(List.of(), lied, "§6.2.7: reported as rolled back, and there");
    }
}
