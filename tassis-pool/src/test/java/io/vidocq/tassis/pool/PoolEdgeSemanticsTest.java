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
package io.vidocq.tassis.pool;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.vidocq.tassis.core.TassisBroker;
import io.vidocq.tassis.core.TassisConnectionFactory;
import jakarta.jms.JMSContext;
import jakarta.jms.JMSSecurityRuntimeException;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** BUG.md T-050, fixed for the broker of the JVM, and T-051. */
@Timeout(value = 20, unit = TimeUnit.SECONDS)
class PoolEdgeSemanticsTest {

    private final String broker = "edge-" + UUID.randomUUID();

    /** usage "Credentials": a wrong password is refused by the broker as without a pool (§6.1.1). */
    @Test
    void aPasswordThatNoLongerHoldsIsRefused() {
        TassisBroker.named(broker).addUser("bob", "one");
        try (TassisConnectionPool pool = TassisConnectionPool.over(new TassisConnectionFactory(broker)).build()) {
            pool.createContext("bob", "one").close();
            TassisBroker.named(broker).addUser("bob", "two");

            assertThrows(JMSSecurityRuntimeException.class, () -> pool.createContext("bob", "one"));
        }
    }

    @Test
    void aRemovedUserIsRefusedAndItsConnectionDropped() {
        TassisBroker.named(broker).addUser("bob", "one");
        try (TassisConnectionPool pool = pool()) {
            pool.createContext("bob", "one").close();
            TassisBroker.named(broker).removeUser("bob");

            assertThrows(JMSSecurityRuntimeException.class, () -> pool.createContext("bob", "one"));
            assertEquals(0, pool.size());
        }
    }

    /** A connection opened while the broker asked for nothing does not survive the first declaration. */
    @Test
    void anAnonymousConnectionIsRefusedOnceTheBrokerIsSecured() {
        try (TassisConnectionPool pool = pool()) {
            pool.createContext().close();
            TassisBroker.named(broker).addUser("bob", "one");

            assertThrows(JMSSecurityRuntimeException.class, pool::createContext);
        }
    }

    @Test
    void anAnonymousConnectionIsRefusedOnceAnonymousIsNoLongerAllowed() {
        TassisBroker.named(broker).addUser("bob", "one").allowAnonymous(true);
        try (TassisConnectionPool pool = pool()) {
            pool.createContext().close();
            TassisBroker.named(broker).allowAnonymous(false);

            assertThrows(JMSSecurityRuntimeException.class, pool::createContext);
        }
    }

    /** Names the open broker never checked are checked once it is secured. */
    @Test
    void credentialsAcceptedByAnOpenBrokerAreRefusedOnceItIsSecured() {
        try (TassisConnectionPool pool = pool()) {
            pool.createContext("eve", "anything").close();
            TassisBroker.named(broker).addUser("bob", "one");

            assertThrows(JMSSecurityRuntimeException.class, () -> pool.createContext("eve", "anything"));
        }
    }

    @Test
    void theNewPasswordAndTheSameDeclaredAgainAreAccepted() {
        TassisBroker.named(broker).addUser("bob", "one");
        try (TassisConnectionPool pool = pool()) {
            pool.createContext("bob", "one").close();
            TassisBroker.named(broker).addUser("bob", "one");
            assertDoesNotThrow(() -> pool.createContext("bob", "one").close());
            TassisBroker.named(broker).addUser("bob", "two");
            assertDoesNotThrow(() -> pool.createContext("bob", "two").close());
        }
    }

    @Test
    void noneOfManyBorrowersIsLentARevokedConnection() throws Exception {
        TassisBroker.named(broker).addUser("bob", "one");
        try (TassisConnectionPool pool = pool();
                ExecutorService borrowers = Executors.newVirtualThreadPerTaskExecutor()) {
            List<JMSContext> lent = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                lent.add(pool.createContext("bob", "one"));
            }
            lent.forEach(JMSContext::close);
            TassisBroker.named(broker).addUser("bob", "two");

            List<Future<?>> attempts = new ArrayList<>();
            for (int i = 0; i < 16; i++) {
                attempts.add(borrowers.submit(() -> assertThrows(JMSSecurityRuntimeException.class,
                        () -> pool.createContext("bob", "one"))));
            }
            for (Future<?> attempt : attempts) {
                attempt.get();
            }
            assertEquals(0, pool.size());
        }
    }

    @Test
    void aLentConnectionOutlivesItsUser() {
        TassisBroker.named(broker).addUser("bob", "one");
        try (TassisConnectionPool pool = pool()) {
            try (JMSContext context = pool.createContext("bob", "one")) {
                TassisBroker.named(broker).removeUser("bob");

                assertDoesNotThrow(() -> context.createProducer().send(context.createQueue("orders"), "still here"));
            }
            assertThrows(JMSSecurityRuntimeException.class, () -> pool.createContext("bob", "one"));
        }
    }

    private TassisConnectionPool pool() {
        return TassisConnectionPool.over(new TassisConnectionFactory(broker)).build();
    }

    /** A duration the settings accept builds a pool, or is refused as a setting. */
    @Test
    void aVeryLongDurationDoesNotOverflow() {
        TassisConnectionFactory factory =
                TassisConnectionFactory.fromUrl("tassis:vm:" + broker + "?pool.idleTimeout=P200000D");

        assertDoesNotThrow(() -> TassisConnectionPool.over(factory).build().close());
    }

    /** usage "Settings": each of the four, in a URL or by key; the connection is kept and lent again. */
    @ParameterizedTest
    @ValueSource(strings = {"acquireTimeout", "idleTimeout", "maxLifetime", "leakThreshold"})
    void eachDurationOfTheSettingsMayBeVeryLong(String name) {
        for (TassisConnectionFactory factory : List.of(
                TassisConnectionFactory.fromUrl("tassis:vm:" + broker + "?pool." + name + "=P200000D"),
                TassisConnectionFactory.from(Map.of("tassis.broker", broker, "tassis.pool." + name, "P200000D")))) {
            try (TassisConnectionPool pool = TassisConnectionPool.over(factory).build()) {
                pool.createContext().close();
                pool.createContext().close();

                assertEquals(1, pool.size());
                assertEquals(1, pool.idle());
            }
        }
    }

    /** The longest durations there are: a borrower waits for the connection, which is kept. */
    @Test
    void theBuilderTakesTheLongestDurations() throws Exception {
        Duration longest = ChronoUnit.FOREVER.getDuration();
        try (TassisConnectionPool pool = TassisConnectionPool.over(new TassisConnectionFactory(broker))
                        .maxSize(1)
                        .acquireTimeout(longest)
                        .idleTimeout(longest)
                        .maxLifetime(longest)
                        .leakThreshold(longest)
                        .build();
                ExecutorService borrowers = Executors.newVirtualThreadPerTaskExecutor()) {
            JMSContext first = pool.createContext();
            Future<?> second = borrowers.submit(() -> pool.createContext().close());
            assertThrows(TimeoutException.class, () -> second.get(200, TimeUnit.MILLISECONDS));
            first.close();
            second.get();

            assertEquals(1, pool.size());
            assertEquals(1, pool.idle());
        }
    }

    /** What ISO-8601 can write and a {@code Duration} cannot hold is a setting error, not an overflow. */
    @ParameterizedTest
    @ValueSource(strings = {"acquireTimeout", "idleTimeout", "maxLifetime", "leakThreshold"})
    void aDurationPastWhatCanBeHeldIsRefusedAsASetting(String name) {
        String url = "tassis:vm:" + broker + "?pool." + name + "=P200000000000000000D";

        IllegalArgumentException refused =
                assertThrows(IllegalArgumentException.class, () -> TassisConnectionFactory.fromUrl(url));
        assertTrue(refused.getMessage().startsWith("tassis.pool." + name + " must be a duration"),
                refused.getMessage());
    }
}
