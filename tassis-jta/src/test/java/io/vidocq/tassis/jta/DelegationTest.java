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
package io.vidocq.tassis.jta;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.vidocq.mansart.transactions.core.MansartTransactionManager;
import jakarta.jms.Connection;
import jakarta.jms.ConnectionFactory;
import jakarta.jms.IllegalStateException;
import jakarta.jms.IllegalStateRuntimeException;
import jakarta.jms.JMSContext;
import jakarta.jms.JMSRuntimeException;
import jakarta.jms.Session;
import jakarta.jms.XAConnection;
import jakarta.jms.XAConnectionFactory;
import jakarta.jms.XAJMSContext;
import jakarta.jms.XASession;
import jakarta.transaction.TransactionManager;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import javax.transaction.xa.XAResource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * What the connection, the session and the context of a transaction hand to the objects under
 * them: every method of their interface that is not refused, with its arguments, and nothing
 * once they are closed.
 */
class DelegationTest {

    /** The methods with a rule of their own, tested apart. */
    private static final Set<String> OWN_RULE = Set.of(
            "close", "commit", "rollback", "recover", "acknowledge", "run", "createSession", "createContext");

    private final TransactionManager transactions = new MansartTransactionManager();

    /** The calls that reached the objects under the wrappers. */
    private final List<String> reached = new ArrayList<>();

    private ConnectionFactory factory;

    @BeforeEach
    void connect() throws Exception {
        factory = TassisJta.over(recording(Both.class), transactions);
        transactions.begin();
    }

    @AfterEach
    void rollback() throws Exception {
        transactions.rollback();
    }

    private interface Both extends ConnectionFactory, XAConnectionFactory {
    }

    @Test
    void aContextHandsItsCallsToTheContextUnderIt() throws Exception {
        JMSContext context = factory.createContext();

        assertDelegates(JMSContext.class, context);

        context.close();
        assertRefusesOnceClosed(JMSContext.class, context, IllegalStateRuntimeException.class);
    }

    @Test
    void aSessionHandsItsCallsToTheSessionUnderIt() throws Exception {
        Session session = factory.createConnection().createSession();

        assertDelegates(Session.class, session);

        session.close();
        assertRefusesOnceClosed(Session.class, session, IllegalStateException.class);
    }

    @Test
    void aConnectionHandsItsCallsToTheConnectionUnderIt() throws Exception {
        Connection connection = factory.createConnection("user", "secret");

        assertDelegates(Connection.class, connection);

        connection.close();
        assertRefusesOnceClosed(Connection.class, connection, IllegalStateException.class);
    }

    @Test
    void whatBelongsToTheTransactionManagerOrAServerIsRefused() throws Exception {
        JMSContext context = factory.createContext("user", "secret");
        Session session = factory.createConnection().createSession(true, Session.SESSION_TRANSACTED);

        assertThrows(JMSRuntimeException.class, context::commit);
        assertThrows(JMSRuntimeException.class, context::rollback);
        assertThrows(JMSRuntimeException.class, context::recover);
        assertThrows(JMSRuntimeException.class, context::acknowledge);
        assertThrows(JMSRuntimeException.class, () -> context.createContext(JMSContext.AUTO_ACKNOWLEDGE));
        assertThrows(jakarta.jms.TransactionInProgressException.class, session::commit);
        assertThrows(jakarta.jms.TransactionInProgressException.class, session::rollback);
        assertThrows(jakarta.jms.TransactionInProgressException.class, session::recover);
        assertThrows(UnsupportedOperationException.class, session::run);
    }

    private <T> void assertDelegates(Class<T> type, T wrapper) throws Exception {
        for (Method method : type.getMethods()) {
            if (OWN_RULE.contains(method.getName())) {
                continue;
            }
            reached.clear();
            Object[] arguments = arguments(method);

            method.invoke(wrapper, arguments);

            assertEquals(List.of(call(method, arguments)), reached, method.toString());
        }
    }

    private <T> void assertRefusesOnceClosed(Class<T> type, T wrapper, Class<? extends Exception> refusal) {
        for (Method method : type.getMethods()) {
            if (OWN_RULE.contains(method.getName())) {
                continue;
            }
            reached.clear();

            InvocationTargetException thrown = assertThrows(InvocationTargetException.class,
                    () -> method.invoke(wrapper, arguments(method)), method.toString());

            assertInstanceOf(refusal, thrown.getCause(), method.toString());
            assertEquals(List.of(), reached, method.toString());
        }
    }

    private static String call(Method method, Object[] arguments) {
        return method.getName() + Arrays.toString(method.getParameterTypes()) + Arrays.toString(arguments);
    }

    /** Values that differ from what a wrapper would pass if it dropped an argument. */
    private static Object[] arguments(Method method) {
        Class<?>[] types = method.getParameterTypes();
        Object[] arguments = new Object[types.length];
        for (int i = 0; i < types.length; i++) {
            if (types[i] == String.class) {
                arguments[i] = "argument" + i;
            } else if (types[i] == boolean.class) {
                arguments[i] = true;
            } else if (types[i] == int.class) {
                arguments[i] = 7;
            }
        }
        return arguments;
    }

    /** An object that records its calls, and answers with further such objects. */
    private <T> T recording(Class<T> type) {
        return type.cast(Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] {type},
                (proxy, method, arguments) -> {
                    reached.add(call(method, arguments == null ? new Object[0] : arguments));
                    Class<?> answer = method.getReturnType();
                    if (answer == boolean.class) {
                        return false;
                    }
                    if (answer == int.class) {
                        return 0;
                    }
                    boolean needed = answer == XAConnection.class || answer == XASession.class
                            || answer == XAJMSContext.class || answer == XAResource.class
                            || answer == Session.class || answer == JMSContext.class;
                    return needed ? recording(answer) : null;
                }));
    }
}
