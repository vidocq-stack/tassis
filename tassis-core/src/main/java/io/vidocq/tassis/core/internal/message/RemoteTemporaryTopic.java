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
package io.vidocq.tassis.core.internal.message;

import jakarta.jms.JMSException;
import jakarta.jms.TemporaryTopic;
import java.util.Objects;

/**
 * A temporary topic as a message that crossed the network names it: its name and its temporary
 * nature (Jakarta Messaging 3.1 §6.2.2), without the connection that created it. Any connection
 * may send to it; only the one that created it may consume from it, and it is deleted through
 * the object that connection created, not through this one.
 */
public record RemoteTemporaryTopic(String name) implements TemporaryTopic {

    public RemoteTemporaryTopic {
        Objects.requireNonNull(name, "name");
    }

    @Override
    public String getTopicName() {
        return name;
    }

    @Override
    public void delete() throws JMSException {
        throw new JMSException("temporary topic " + name
                + " is deleted through the object the connection that created it was given");
    }

    @Override
    public String toString() {
        return name;
    }
}
