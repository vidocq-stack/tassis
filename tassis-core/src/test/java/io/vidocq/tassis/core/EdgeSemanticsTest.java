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
package io.vidocq.tassis.core;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jakarta.jms.Connection;
import jakarta.jms.InvalidSelectorException;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.Queue;
import jakarta.jms.Session;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Behaviour at the edges of the specification (BUG.md T-044 to T-046). */
@Timeout(value = 20, unit = TimeUnit.SECONDS)
class EdgeSemanticsTest {

    private final TassisConnectionFactory factory = new TassisConnectionFactory("edge-" + UUID.randomUUID());

    private boolean selected(String selector) throws JMSException {
        try (Connection connection = factory.createConnection()) {
            connection.start();
            Session session = connection.createSession();
            Queue queue = session.createQueue("q-" + UUID.randomUUID());
            Message message = session.createMessage();
            message.setDoubleProperty("negativeZero", -0.0);
            message.setDoubleProperty("nan", Double.NaN);
            message.setLongProperty("minusOne", -1L);
            message.setLongProperty("min", Long.MIN_VALUE);
            session.createProducer(queue).send(message);
            return session.createConsumer(queue, selector).receive(200) != null;
        }
    }

    /** §3.8.1.1: Java numeric promotion, in which -0.0 equals 0. */
    @Test
    void negativeZeroEqualsZero() {
        assertAll(
                () -> assertEquals(true, selected("negativeZero = 0"), "negativeZero = 0"),
                () -> assertEquals(true, selected("negativeZero >= 0.0"), "negativeZero >= 0.0"),
                () -> assertEquals(false, selected("negativeZero < 0"), "negativeZero < 0"));
    }

    /** §3.8.1.1: in Java arithmetic NaN is neither equal to nor greater than anything. */
    @Test
    void notANumberIsNeitherEqualNorGreater() {
        assertAll(
                () -> assertEquals(false, selected("nan = nan"), "nan = nan"),
                () -> assertEquals(false, selected("nan > 1000"), "nan > 1000"),
                () -> assertEquals(true, selected("nan <> nan"), "nan <> nan"));
    }

    /** §3.8.1.1: exact numeric literals use the Java syntax, hexadecimal and octal included. */
    @Test
    void hexadecimalAndOctalLiteralsCoverTheWholeLong() {
        assertAll(
                () -> assertDoesNotThrow(() -> assertEquals(true, selected("minusOne = 0xFFFFFFFFFFFFFFFF"))),
                () -> assertDoesNotThrow(() -> assertEquals(true, selected("min = 0x8000000000000000"))),
                () -> assertDoesNotThrow(() -> assertEquals(true, selected("minusOne = 01777777777777777777777"))));
    }

    /** §3.8.1.1: every ordering with NaN is false in Java, whether NaN is read or computed. */
    @Test
    void notANumberOrdersWithNothing() {
        assertAll(
                () -> assertEquals(false, selected("nan < 1000"), "nan < 1000"),
                () -> assertEquals(false, selected("nan <= nan"), "nan <= nan"),
                () -> assertEquals(false, selected("nan >= nan"), "nan >= nan"),
                () -> assertEquals(false, selected("nan = 0"), "nan = 0"),
                () -> assertEquals(true, selected("nan <> 0"), "nan <> 0"),
                () -> assertEquals(false, selected("nan BETWEEN 0 AND 1000"), "nan BETWEEN"),
                // §3.8.1.1 defines NOT BETWEEN as "< low OR > high", not as the negation of BETWEEN.
                () -> assertEquals(false, selected("nan NOT BETWEEN 0 AND 1000"), "nan NOT BETWEEN"),
                () -> assertEquals(true, selected("NOT (nan > 1000)"), "NOT (nan > 1000)"),
                () -> assertEquals(false, selected("0.0 / 0.0 = 0.0 / 0.0"), "computed NaN"));
    }

    /** A hexadecimal or octal literal is the 64 bits it writes, and a sign negates it as in Java. */
    @Test
    void signedHexadecimalAndOctalLiteralsFollowJava() {
        assertAll(
                () -> assertEquals(true, selected("minusOne = 0xffffffffffffffffL"), "suffix"),
                () -> assertEquals(true, selected("minusOne = -0x1"), "-0x1"),
                () -> assertEquals(true, selected("minusOne = -01"), "-01"),
                () -> assertEquals(true, selected("-0xFFFFFFFFFFFFFFFF = 1"), "negated all ones"),
                () -> assertEquals(true, selected("min = -0x8000000000000000"), "negated sign bit"),
                () -> assertEquals(true, selected("min = 01000000000000000000000"), "octal sign bit"),
                () -> assertEquals(true, selected("0xFFFFFFFF = 4294967295"), "no 32-bit literals"));
    }

    /** More than 64 bits, and a decimal literal past the largest long, stay refused. */
    @Test
    void literalsBeyondALongAreRefused() {
        assertAll(
                () -> assertThrows(InvalidSelectorException.class, () -> selected("min = 0x10000000000000000")),
                () -> assertThrows(InvalidSelectorException.class, () -> selected("min = 02000000000000000000000")),
                () -> assertThrows(InvalidSelectorException.class, () -> selected("min = 9223372036854775808")));
    }

    /** §3.4.7, §3.5.11: a message never delivered from this queue is not a redelivery. */
    @Test
    void browsingAResentMessageDoesNotShowThePreviousDeliveries() throws JMSException {
        try (Connection connection = factory.createConnection()) {
            connection.start();
            Session session = connection.createSession(Session.CLIENT_ACKNOWLEDGE);
            Queue first = session.createQueue("first");
            Queue second = session.createQueue("second");
            session.createProducer(first).send(session.createTextMessage("m"));
            MessageConsumer consumer = session.createConsumer(first);
            assertNotNull(consumer.receive(2_000));
            session.recover();
            Message redelivered = consumer.receive(2_000);
            redelivered.acknowledge();

            session.createProducer(second).send(redelivered);
            Message browsed = (Message) session.createBrowser(second).getEnumeration().nextElement();

            assertFalse(browsed.getJMSRedelivered(), "JMSRedelivered");
            assertFalse(browsed.propertyExists("JMSXDeliveryCount") && browsed.getIntProperty("JMSXDeliveryCount") > 1,
                    "JMSXDeliveryCount of the previous queue");
        }
    }

    /** §3.4.7: a send stores a message that was never delivered; the sender's own object keeps what it was. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aResentMessageStartsAfreshAndTheSendersObjectIsUntouched(boolean transacted) throws JMSException {
        try (Connection connection = factory.createConnection()) {
            connection.start();
            Session session = connection.createSession(Session.CLIENT_ACKNOWLEDGE);
            Queue first = session.createQueue("first-" + transacted);
            Queue second = session.createQueue("second-" + transacted);
            session.createProducer(first).send(session.createTextMessage("m"));
            MessageConsumer consumer = session.createConsumer(first);
            assertNotNull(consumer.receive(2_000));
            session.recover();
            Message redelivered = consumer.receive(2_000);
            redelivered.acknowledge();

            Session sending = connection.createSession(transacted ? Session.SESSION_TRANSACTED : Session.AUTO_ACKNOWLEDGE);
            sending.createProducer(second).send(redelivered);
            if (transacted) {
                sending.commit();
            }

            Message browsed = (Message) session.createBrowser(second).getEnumeration().nextElement();
            assertFalse(browsed.getJMSRedelivered(), "JMSRedelivered");
            assertFalse(browsed.propertyExists("JMSXDeliveryCount"), "JMSXDeliveryCount");
            assertTrue(redelivered.getJMSRedelivered(), "the sender's JMSRedelivered");
            assertEquals(2, redelivered.getIntProperty("JMSXDeliveryCount"), "the sender's JMSXDeliveryCount");
        }
    }
}
