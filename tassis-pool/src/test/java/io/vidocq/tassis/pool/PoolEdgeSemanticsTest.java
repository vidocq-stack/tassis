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
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.vidocq.tassis.core.TassisBroker;
import io.vidocq.tassis.core.TassisConnectionFactory;
import jakarta.jms.JMSSecurityRuntimeException;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** BUG.md T-050 and T-051. */
@Timeout(value = 20, unit = TimeUnit.SECONDS)
class PoolEdgeSemanticsTest {

    private final String broker = "edge-" + UUID.randomUUID();

    /** usage "Credentials": a wrong password is refused by the broker as without a pool (§6.1.1). */
    @Test
    @Disabled("T-050 (#31): open, see BUG.md")
    void aPasswordThatNoLongerHoldsIsRefused() {
        TassisBroker.named(broker).addUser("bob", "one");
        try (TassisConnectionPool pool = TassisConnectionPool.over(new TassisConnectionFactory(broker)).build()) {
            pool.createContext("bob", "one").close();
            TassisBroker.named(broker).addUser("bob", "two");

            assertThrows(JMSSecurityRuntimeException.class, () -> pool.createContext("bob", "one").close());
        }
    }

    /** A duration the settings accept builds a pool, or is refused as a setting. */
    @Test
    @Disabled("T-051 (#32): open, see BUG.md")
    void aVeryLongDurationDoesNotOverflow() {
        TassisConnectionFactory factory =
                TassisConnectionFactory.fromUrl("tassis:vm:" + broker + "?pool.idleTimeout=P200000D");

        assertDoesNotThrow(() -> TassisConnectionPool.over(factory).build().close());
    }
}
