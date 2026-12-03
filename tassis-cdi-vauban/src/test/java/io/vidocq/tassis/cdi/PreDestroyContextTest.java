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
package io.vidocq.tassis.cdi;

import static org.junit.jupiter.api.Assertions.assertThrows;

import io.vidocq.tassis.cdi.app.Farewell;
import io.vidocq.tassis.core.TassisConnectionFactory;
import io.vidocq.vauban.core.container.VaubanContainer;
import jakarta.jms.JMSContext;
import jakarta.jms.JMSRuntimeException;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** BUG.md T-052. */
@Timeout(value = 20, unit = TimeUnit.SECONDS)
class PreDestroyContextTest {

    /** §12.4.4: the context of a request is closed with it, and its temporary queue goes. */
    @Test
    @Disabled("T-052 (#25): open, see BUG.md")
    void aContextFirstUsedInPreDestroyIsClosedWithTheRequest() {
        String broker = "cdi-" + UUID.randomUUID();
        System.setProperty("tassis.broker", broker);
        var builder = VaubanContainer.builder();
        for (Class<?> bean : TassisCdi.BEANS) {
            builder.addBeanClass(bean);
        }
        builder.addBeanClass(Farewell.class);
        try (VaubanContainer container = builder.build()) {
            Farewell farewell = container.select(Farewell.class);
            container.requestContext().runInScope(farewell::touch);

            try (JMSContext outside = new TassisConnectionFactory(broker).createContext()) {
                var producer = outside.createProducer();
                var temporary = Farewell.CREATED.get();
                assertThrows(JMSRuntimeException.class, () -> producer.send(temporary, "late"),
                        "the temporary queue outlived the request: its connection was never closed");
            }
        } finally {
            System.clearProperty("tassis.broker");
        }
    }
}
