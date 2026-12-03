# BUG.md — Tassis

Reproducible bugs (internal issue, regression, incorrect behavior not yet fixed).
Entry format: `short id · date · symptom · minimal repro · cause hypothesis · status`.

## T-001 · 2026-10-10 · closing a session did not wait for a listener that had removed itself

- **Symptom**: `Session.close()` (and `Connection.close()`) returned while an `onMessage` was
  still running, and gave the message that listener was processing back to the broker: with
  automatic acknowledgement it was delivered a second time, to another consumer, while the
  first delivery was still being processed.
- **Minimal repro**: a listener calls `consumer.setMessageListener(null)` on its own consumer,
  then keeps working; another thread closes the session.
  `AsynchronousDeliveryTest.closingTheSessionWaitsForAListenerThatRemovedItself`.
- **Cause**: a consumer waits for its dispatcher thread when it is closed, but a listener that
  removes itself cannot be made to wait for its own thread, so the consumer forgets the
  dispatcher at once. Nothing else waited for the listener in progress. Present since M6;
  found by the concurrency review of M11.2 (§6.2.15).
- **Status**: **fixed** in M11.2: `TassisSession.shut()` waits for the listener in progress of
  the session before giving back what the session holds.
- **Follow-up** (2026-12-02): `MessageConsumer.close()` called from another thread in the same
  situation returned without waiting for that listener (§8.8). **Fixed**: the session records
  the consumer whose listener is running, and the close of that consumer waits for it
  (`AsynchronousDeliveryTest.closingTheConsumerWaitsForAListenerThatRemovedItself`).


## T-002 · 2026-10-12 · the server answered a client tens of milliseconds late

- **Symptom**: against a `TassisServer`, each exchange of a third-party client took some 48 ms:
  Apache Qpid JMS sent and received 21 messages a second,
  and the Tassis client took 51 ms to open a connection. Nothing failed, so no test saw it.
- **Minimal repro**: `java -jar tassis-bench/target/benchmarks.jar RoundTripBench -p
  provider=qpid-tassis -p size=100`, and `PoolBench -p broker=network -p source=direct`
  (`BENCH.md`, BENCH-20261012-01).
- **Cause**: the server left the algorithm of Nagle on the sockets it accepts
  (`TassisServer.accept`), where the Tassis client turns it off on its own
  (`AmqpBrokerConnection.establish`). A server answers with small frames, one after the other;
  the second waited for the client to acknowledge the first, which a client delays by up to
  40 ms. Present since M11.3b; found by the first benchmarks of M12.
- **Status**: **fixed** in M12-1: `TassisServer.prepared` sets `TCP_NODELAY` on every accepted
  socket (`TassisServerTest.theSocketOfAClientSendsItsFramesWithoutWaiting`); the figures after
  the fix are BENCH-20261012-02.


## T-003 · 2026-11-17 · a server that was closed still held its port

- **Symptom**: right after `TassisServer.close()` had returned, a client could still connect to
  the port and was dropped a moment later, and a server started on the same port failed with
  `cannot listen on port N` (`Address already in use`). On a busy machine only. It was seen
  as `TlsNetworkClientTest.aBrokerThatIsNotThereIsReportedAsSuch` failing on two CI runners at
  once, on the build of `main` and on the one of its pull request (2026-11-17): "could not
  make an encrypted connection (TLS): Remote host terminated the handshake" where "cannot be
  reached" was expected. In clear the same client reads an end of stream, which is reported
  as "cannot be reached", so the scenario passed and no test saw the defect.
- **Minimal repro**: keep every carrier of the virtual threads busy, close the server, then
  connect to its port or start a server on it:
  `TassisServerTest.aClientIsRefusedOnceTheServerIsClosed` and
  `theNextServerStartsOnThePortOfOneThatIsClosed`. Without Tassis: a `ServerSocket`, a virtual
  thread in `accept()`, and `close()` from another thread while the carriers are busy. The
  close returns at once, a connect then succeeds, a bind fails, and `accept()` returns that
  client once its thread runs. With a platform thread in `accept()` the connect is refused
  and the bind succeeds.
- **Cause**: the server accepts on a virtual thread, and `close()` did not wait for it. For a
  virtual thread blocked in `accept()`, closing the `ServerSocket` only wakes the thread up:
  the socket of the listener is closed by that thread, when it runs again. Until then the
  system takes clients in on the port, and the thread accepts one more of them on its way
  out, which the server then drops. Present since M11.3b.
- **Status**: **fixed**: `TassisServer.close()` waits for the thread that accepts before it
  ends the connections, as the `stop()` of Chappe does. A thread that is interrupted does not
  wait, and stays interrupted
  (`TassisServerTest.aThreadInterruptedWhileItClosesTheServerStaysInterrupted`).


## T-004 · 2026-11-17 · a broker that cut the TLS handshake short was reported as one that cannot be reached

- **Symptom**: a client that asks for an encrypted connection (`tassis:amqps://`) to a port that
  does not encrypt was told one of two things, depending on which came first: "the broker
  and the client could not make an encrypted connection (TLS)", or "the broker cannot be
  reached: Connection reset" (or "Broken pipe"). The second sends the reader to the network,
  where nothing is wrong: the port was reached. It was seen as
  `TlsNetworkClientTest.aClientThatWantsEncryptionRefusesAPortInClear` failing on macOS, three
  runs out of four on 2026-11-17, on `main` too; it had not failed on the CI runners (Linux).
- **Minimal repro**: a socket that accepts a client and resets its connection (closed with
  `SO_LINGER` at 0), and a factory `tassis:amqps://` on its port:
  `TlsNetworkClientTest.aBrokerThatCutsTheHandshakeShortWasReached`.
- **Cause**: a broker in clear reads the first octets of the TLS handshake as a protocol
  header, answers with its own and closes; closing a socket on what it has not read resets
  the connection. The client then reads either the answer or the end of the connection,
  which the JDK reports as an `SSLException`, or the reset, which comes out of
  `SSLSocket.startHandshake()` as a plain `SocketException`. A handshake that runs out of time
  comes out as a `SocketTimeoutException` in the same way. `AmqpBrokerConnection.establish`
  reported every `IOException` that is not an `SSLException` as a broker that cannot be
  reached. Present since M11.3d-2.
- **Status**: **fixed**: `AmqpBrokerConnection.secured` reports whatever fails during the
  handshake as a failure of the handshake. The connection is made before the handshake
  starts, so nothing that fails there means that the broker cannot be reached.


## T-005 · 2026-11-18 · the test of T-004 could reset the client before its connect was finished

- **Symptom**: `TlsNetworkClientTest.aBrokerThatCutsTheHandshakeShortWasReached` failed on a CI
  runner (Linux), twice in a row in the same job: "the broker at localhost:37001 cannot be
  reached: Connection reset by peer (connect failed)", where a failure of the TLS handshake was
  expected. The defect is in the test: the client reported what happened to it correctly.
- **Minimal repro**: not kept in the build, since it opens its window only now and then. Keep
  all carriers of the virtual threads busy but one, then create the connection on a virtual
  thread and occupy the last carrier behind it: when the client parks in its connect
  (`NioSocketImpl.timedFinishConnect`), nothing can resume it. A platform thread then accepts
  the client and resets it (the old `resetTheNextClient`), and the carriers are released.
  The client finds the reset when it finishes its connect, and reports "cannot be reached:
  Connection reset by peer" (macOS, 2026-11-18: on the third attempt). With the fix below the
  same interleaving gives "could not make an encrypted connection (TLS): Connection reset".
- **Cause**: the fake broker of the test reset the client as soon as it had accepted it. A
  non-blocking connect returns before it is finished, and the client checks whether it
  succeeded afterwards (`Net.pollConnectNow`, which reads `SO_ERROR`). In this test the connect
  runs on the platform thread of `assertTimeoutPreemptively`. When that thread came back to it
  only after the reset had arrived, the connect itself failed with `ECONNRESET`, before any
  handshake. `AmqpBrokerConnection.establish` rightly reports a connect that fails as a broker
  that cannot be reached. Present since T-004.
- **Status**: **fixed** in the test: `resetTheNextClient` reads the first octet the client
  sends, the start of its ClientHello, before it resets the connection, so the reset always
  falls inside the handshake. The read gives up after 10 s, so the test cannot hang.


## T-006 · 2026-12-03 · a rollback from outside lets the session send outside the transaction

- **Symptom**: found by reading the code (review of M13-2), not reproduced. If a transaction
  manager calls `XAResource.rollback` on a branch the session is still associated with, without
  `end` first and while the application goes on using the session, what it sends afterwards is
  sent at once, and what it receives is acknowledged at once.
- **Minimal repro**: none yet. `start`, then `rollback` of the same branch from another thread,
  then a send on the session.
- **Cause**: `TassisXAResource.rolledBackHere` dissociates the session (`leave`). The timeout of
  the resource itself (`expire`) keeps the session associated; an external rollback does not.
  Present since M13-1. `mansart-transactions` only marks a transaction that times out, from
  what its `MansartTransaction.expire` does, so it is not concerned.
- **Status**: open.


## T-007 · 2026-12-03 · a deep or long selector overflows the stack

- **Symptom**: `StackOverflowError` instead of `InvalidSelectorException` (Jakarta Messaging 3.1
  §3.8). Through the network the reader thread of the connection dies of it: the server answers
  the attach with a `close` instead of refusing the link. A long flat selector is accepted and
  fails later, when it is evaluated: on a topic, `send` throws after the subscriptions served
  before that one have received the message, so a send reported as failed is partly done, and a
  durable subscription with such a selector makes every later publication fail.
- **Minimal repro**: `SelectorBoundsTest` (parentheses, `NOT`, unary minus, 100 000 `OR`);
  `TassisServerTest.aDeeplyNestedSelectorOfTheNetworkIsRefused`. Measured on a fresh virtual
  thread (Temurin 25, Linux): 1 000 nested parentheses, about 2 000 characters, already
  overflow. Partial publication seen once with a probe, not kept in the build: two shared
  durable subscriptions of a topic, the second with 32 000 `OR` terms.
- **Cause**: `SelectorParser` is recursive and `Expression.evaluate` walks a tree as deep as the
  selector is long; nothing bounds either. `AmqpConnection` and `Broker.deliver` do not expect
  an `Error`.
- **Status**: **fixed**: `SelectorParser` refuses more than 100 levels of nesting and more than
  100 arithmetic operators; `AND` and `OR` hold the list of their operands, so a long list of
  conditions is one level. The reason of a refusal quotes the
  start of the selector only: quoting it whole did not fit in a frame, and the connection was
  closed instead of the link being refused.


## T-008 · 2026-12-03 · a `LIKE` pattern with several `%` can stop the whole broker

- **Symptom**: one evaluation takes seconds to minutes, under the lock of the broker: a client of
  another queue cannot send in the meantime. A network client needs no more than one receiving
  link with a selector and one message.
- **Minimal repro**:
  `SelectorBoundsTest.aPatternWithManyWildcardsIsEvaluatedInABoundedTime`;
  `TassisServerTest.aCostlySelectorDoesNotStallTheOtherClients`. Pattern `'%a%a…%b'` against a
  string of `a`: 6 `%` and 200 characters took 6 s, 8 `%` and 100 characters 47 s (one run of a
  probe, WSL2, 16 processors; orders of magnitude, not a benchmark).
- **Cause**: `SelectorParser.likePattern` turns `%` into `.*` of a backtracking `java.util.regex`
  pattern, and selectors are evaluated under the broker lock.
- **Status**: **fixed**: `LikePattern` replaces the regular expression; it only ever goes back to
  the last `%`. A pattern and a value that are both very long still cost the product of their
  lengths under the lock of the broker.
