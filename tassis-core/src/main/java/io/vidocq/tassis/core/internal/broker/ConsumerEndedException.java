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
package io.vidocq.tassis.core.internal.broker;

import jakarta.jms.IllegalStateException;

/**
 * The broker ended a consumer of its own accord: its destination was deleted, for instance. The
 * connection is fine, the consumer receives nothing more. A receive throws this; for a consumer
 * with a listener, which nothing else would tell, it goes to the exception listener.
 */
public final class ConsumerEndedException extends IllegalStateException {

    private static final long serialVersionUID = 1L;

    /**
     * @param reason what happened, with what the broker said of it
     * @param errorCode the broker's name for it, or {@code null} if it gave none
     */
    public ConsumerEndedException(String reason, String errorCode) {
        super(reason, errorCode);
    }
}
