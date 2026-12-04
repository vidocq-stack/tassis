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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** How a frame is read from a client, which says its size before it sends it. */
@Timeout(value = 10, unit = TimeUnit.SECONDS)
class FrameOctetsTest {

    private static final int SIZE = 256 * 1024;
    private static final byte[] START = {0, 4, 0, 0};

    /** Tells the largest room it was given to read into: what the reader had reserved. */
    private static final class Measured extends ByteArrayInputStream {

        private int largest;

        private Measured(byte[] octets) {
            super(octets);
        }

        @Override
        public synchronized int read(byte[] into, int offset, int length) {
            largest = Math.max(largest, into.length);
            return super.read(into, offset, length);
        }
    }

    @Test
    void theSizeAClientAnnouncesIsNotReservedBeforeTheOctetsCome() {
        Measured nothingMore = new Measured(new byte[0]);

        assertThrows(EOFException.class, () -> FrameOctets.read(nothingMore, START, SIZE));

        assertTrue(nothingMore.largest <= 64 * 1024, "reserved " + nothingMore.largest + " octets for none received");
    }

    @Test
    void aLargeFrameArrivesWhole() throws IOException {
        byte[] frame = new byte[SIZE];
        for (int i = 0; i < frame.length; i++) {
            frame[i] = (byte) i;
        }
        System.arraycopy(START, 0, frame, 0, START.length);
        byte[] rest = Arrays.copyOfRange(frame, START.length, frame.length);

        assertArrayEquals(frame, FrameOctets.read(new ByteArrayInputStream(rest), START, SIZE));
    }
}
