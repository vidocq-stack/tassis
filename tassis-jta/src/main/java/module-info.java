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
/**
 * Jakarta Transactions enlistment of Tassis sessions (Jakarta Messaging 3.1 §12.3). It depends on
 * the Jakarta Transactions API, never on a transaction manager: the application or its runtime
 * brings the implementation.
 */
module io.vidocq.tassis.jta {
    requires transitive io.vidocq.tassis.core;
    requires transitive jakarta.transaction;

    // Only for the injected contexts (TassisJtaCdi): TassisJta needs no CDI container, no Vauban
    // and no tassis-cdi-vauban. The CDI API jars are still needed: jakarta.transaction requires them.
    requires static io.vidocq.tassis.cdi.vauban;
    requires static jakarta.cdi;
    requires static jakarta.inject;
    requires static io.vidocq.vauban.api;

    provides io.vidocq.vauban.api.VaubanComponentProvider
            with io.vidocq.tassis.jta.internal.cdi._VaubanComponents;

    exports io.vidocq.tassis.jta;
}
