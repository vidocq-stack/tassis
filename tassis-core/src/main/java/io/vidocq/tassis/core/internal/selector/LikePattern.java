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
package io.vidocq.tassis.core.internal.selector;

/**
 * The pattern of a {@code LIKE} (Jakarta Messaging 3.1 §3.8.1.1). Not a regular expression of
 * the JDK: one that backtracks takes a time that grows exponentially with the number of
 * wildcards, and a selector is evaluated under the lock of the broker. Here only the last
 * {@code %} is ever tried again, so the time is at most the length of the value times that of
 * the pattern.
 */
final class LikePattern {

    /** {@code %}: not a code point. */
    static final int ANY_SEQUENCE = -1;

    /** {@code _}: not a code point. */
    static final int ANY_CHARACTER = -2;

    // Code points, and the two wildcards above.
    private final int[] pattern;

    LikePattern(int[] pattern) {
        this.pattern = pattern;
    }

    boolean matches(String value) {
        int at = 0;
        int next = 0;
        // Where to start again: after the last '%' met, and one character further in the value.
        int afterSequence = -1;
        int taken = 0;
        while (at < value.length()) {
            int c = value.codePointAt(at);
            if (next < pattern.length && pattern[next] == ANY_SEQUENCE) {
                afterSequence = ++next;
                taken = at;
            } else if (next < pattern.length && (pattern[next] == ANY_CHARACTER || pattern[next] == c)) {
                next++;
                at += Character.charCount(c);
            } else if (afterSequence >= 0) {
                next = afterSequence;
                taken += Character.charCount(value.codePointAt(taken));
                at = taken;
            } else {
                return false;
            }
        }
        while (next < pattern.length && pattern[next] == ANY_SEQUENCE) {
            next++;
        }
        return next == pattern.length;
    }
}
