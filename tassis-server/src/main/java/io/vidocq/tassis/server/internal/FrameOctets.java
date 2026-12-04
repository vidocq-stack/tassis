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
package io.vidocq.tassis.server.internal;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;

/** The octets of a frame, as they come from a client. */
final class FrameOctets {

    private FrameOctets() {
    }

    /**
     * The whole frame of {@code size} octets whose first ones, {@code start}, are read already.
     *
     * @throws EOFException if the client closes the connection before the end of the frame
     */
    static byte[] read(InputStream in, byte[] start, int size) throws IOException {
        byte[] frame = new byte[size];
        System.arraycopy(start, 0, frame, 0, start.length);
        int rest = size - start.length;
        if (in.readNBytes(frame, start.length, rest) < rest) {
            throw new EOFException("the client closed the connection in the middle of a frame");
        }
        return frame;
    }
}
