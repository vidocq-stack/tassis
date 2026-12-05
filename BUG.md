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

- **Symptom**: found by reading the code (review of M13-2). If a transaction
  manager calls `XAResource.rollback` on a branch the session is still associated with, without
  `end` first and while the application goes on using the session, what it sends afterwards is
  sent at once, and what it receives is acknowledged at once.
- **Minimal repro** (reproduced 2026-12-03): `start`, then `rollback` of the same branch,
  then a send or a receive on the session.
  `DistributedTransactionEdgeTest.sendAfterAnExternalRollbackDoesNotEscapeTheTransaction` (the message is on the queue at
  once) and `aReceiveAfterAnExternalRollbackIsNotAcknowledgedAtOnce` (closing the session does
  not give the message back).
- **Cause**: `TassisXAResource.rolledBackHere` dissociates the session (`leave`). The timeout of
  the resource itself (`expire`) keeps the session associated; an external rollback does not.
  Present since M13-1. `mansart-transactions` only marks a transaction that times out, from
  what its `MansartTransaction.expire` does, so it is not concerned.
- **Status**: **fixed**: the session goes on working for the rolled-back branch; what it does then is dropped. `end` answers `XA_RBROLLBACK`, a new `start` leaves the branch, and the second phase answers `XAER_NOTA`. A transaction manager that calls neither `end` nor `start` leaves the session there.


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


## T-009 · 2026-12-03 · a message a listener was processing at `start` joins the branch

- **Symptom**: a message delivered to a listener while the session worked for no branch becomes
  part of the branch started during `onMessage`. Rolling the branch back redelivers it, although
  the listener returned successfully; a branch that did nothing itself votes `XA_OK`, not
  `XA_RDONLY`.
- **Minimal repro**: a listener on an `XASession`, outside any branch; while `onMessage` runs,
  `start`; let it return; `end`, `rollback`.
  `DistributedTransactionEdgeTest.aMessageDeliveredBeforeStartIsNotPartOfTheBranch` and
  `aBranchThatDidNothingVotesReadOnlyWhateverAListenerWasDoing`.
- **Cause**: an automatically acknowledged listener delivery waits in `TassisSession.unsettled`
  until `onMessage` returns. `associate` adds the branch's work to that list without setting
  aside what is already there, so `dissociate` takes it with the branch. This contradicts "whether
  a message belongs to a branch is decided when it arrives". Present since M13-1.
- **Status**: **fixed**: a listener delivery made outside any branch is kept apart (`TassisSession.outsideBranches`) and is acknowledged or redelivered when `onMessage` returns.


## T-010 · 2026-12-03 · `unsubscribe` succeeds while a transaction holds a message, which a rollback then loses

- **Symptom**: `Session.unsubscribe` deletes a durable subscription while a message consumed from
  it is part of a pending transaction. The rollback of a prepared branch then drops the message,
  also for a subscription created again under the same name. The Javadoc of `unsubscribe` calls
  this erroneous (a message "part of a pending transaction or has not been acknowledged").
- **Minimal repro**: durable subscriber, receive in a branch, `end`, `prepare`, close the
  subscriber, `unsubscribe`, subscribe again, `rollback`: nothing comes back.
  `DistributedTransactionEdgeTest.aRollbackAfterARefusedUnsubscribeGivesTheMessageBack`,
  `unsubscribeIsRefusedWhileAPreparedBranchHoldsAMessage`,
  `unsubscribeIsRefusedWhileAnUnpreparedBranchHoldsAMessage`, and, without XA,
  `unsubscribeIsRefusedWhileALocalTransactionHoldsAMessage`.
  The replacement of the subscription by another selector or topic lost the message in the same
  way (`aDurableSubscriptionIsNotReplacedWhileAPreparedBranchHoldsAMessage`).
- **Cause**: `Broker.unsubscribe` only looks at the number of consumers; neither the unsettled
  deliveries of the connections nor `Broker.prepared` are consulted. `Broker.remove` marks the
  storage deleted, and `giveBack` drops what returns to it. Not specific to XA: local
  transactions and client-acknowledged sessions are concerned too.
- **Status**: **fixed**: a queue or subscription counts the messages taken from it that are
  neither settled nor given back, prepared branches included, and the broker refuses to delete
  or to replace a durable subscription while there is one. The deletion of a temporary topic
  still takes its durable subscriptions with it, whatever they hold.


## T-011 · 2026-12-03 · `start` accepts the identifier of a prepared branch

- **Symptom**: `start(xid, TMNOFLAGS)` succeeds although the broker holds a prepared branch of
  that identifier, where `XAER_DUPID` is expected.
- **Minimal repro**: `start`, send, `end`, `prepare`, then `start` with the same identifier.
  `DistributedTransactionEdgeTest.startingTheXidOfAPreparedBranchIsADuplicate`.
- **Cause**: `TassisXAResource.start` only looks at the branches of its own resource, not at
  `Broker.prepared`. By reading the code, not reproduced: while the second branch exists,
  `commit(xid, false)` of the prepared one answers `XAER_PROTO`, and `prepare` of the second
  answers `XA_RBROLLBACK`.
- **Status**: **fixed**: `start` asks the broker (`holdsPrepared`) and answers `XAER_DUPID`.


## T-012 · 2026-12-03 · a prepared branch is reported as unknown to `prepare` and one-phase `commit`

- **Symptom**: `commit(xid, true)` and a second `prepare(xid)` of a prepared branch answer
  `XAER_NOTA` ("no branch ... is in progress"), where the XA protocol error `XAER_PROTO` is
  expected. A transaction manager may conclude that the branch is gone while it stays in doubt.
- **Minimal repro**: `DistributedTransactionEdgeTest.aOnePhaseCommitOfAPreparedBranchIsAProtocolError` and
  `preparingAPreparedBranchAgainIsAProtocolError`.
- **Cause**: `TassisXAResource.known` only looks at the unprepared branches of the resource.
  Present since M13-1.
- **Status**: **fixed**: `prepare` and one-phase `commit` of a prepared branch answer `XAER_PROTO`.


## T-020 · 2026-12-03 · a client that trickles octets is never given up during the opening

- **Symptom**: a client that sends one octet every 2.5 s is still connected after 15 s, in clear and over TLS, although the reference page gives 10 s to authenticate and open a connection.
- **Minimal repro**: `TassisServerTest.aClientThatTricklesItsOpeningInClearIsGivenUp`, `TassisServerTest.aClientThatTricklesItsTlsHandshakeIsGivenUp`.
- **Cause**: `Limits.HANDSHAKE_TIME_OUT` was the read time-out of the socket (`AmqpConnection.read`), so it bounded each read, not the whole opening.
- **Status**: **fixed**: `AmqpConnection` gives the opening one deadline, counted from the accept and held by a virtual thread, which closes the TCP socket (`abort`) if the connection is not open by then, in clear and over TLS.


## T-021 · 2026-12-03 · unfinished messages are not bounded per connection

- **Symptom**: one connection that leaves a transfer unfinished (`more=true`) on each of many links makes the server keep all of them. With `-Xmx256m` the reader thread fails with `OutOfMemoryError`.
- **Minimal repro**: 8 links, 120 MiB of unfinished messages, accepted; `TassisServerTest.theUnfinishedMessagesOfOneConnectionAreBounded` now tests the bound at its edge. No bound was specified: 64 MiB was chosen with the fix. The heap figure comes from a separate server JVM sent up to 40 links of 15 MiB.
- **Cause hypothesis**: `MAX_MESSAGE_SIZE` (16 MiB) is checked per `IncomingLink.partial`; handles go to 65535 on 1024 sessions, and nothing adds them up.
- **Status**: **fixed**. The messages a connection is still putting back together may add up to 64 MiB (`Limits.MAX_UNFINISHED_OCTETS`); beyond it the connection is closed with `amqp:resource-limit-exceeded`. A delivery that completes or is aborted, a detached link and an ended session give their octets back. An `aborted` transfer now ends its delivery even with `more=true`. Tests: `TassisServerTest.theUnfinishedMessagesOfOneConnectionAreBounded` and the four release tests next to it.


## T-022 · 2026-12-03 · no bound on connections; each may reserve 256 KiB with four octets

- **Symptom**: a server with `-Xmx128m` fails with `OutOfMemoryError` after about 385 connections that went through SASL `ANONYMOUS`, sent the AMQP header and then only the size of a 256 KiB frame. 4000 idle connections before SASL were all accepted (heap used 32 MiB): before authentication a frame is limited to 512 octets.
- **Minimal repro**: a separate server JVM and a client doing the above. The build does not reproduce the `OutOfMemoryError` (it needs a limited heap); it tests the two causes: `ConnectionLimitTest` and `FrameOctetsTest`.
- **Cause**: `AmqpConnection.readFrame` allocated `new byte[size]` on the size announced; `TassisServer.accept` counted no connection. On a broker that is not secured, or for any authenticated user.
- **Status**: **fixed**: a server holds 256 connections at most unless told otherwise (`TassisServer.Builder.maxConnections`) and closes the ones beyond, and a frame is allocated as its octets come (`FrameOctets`). A heap too small for what that many connections can really send still needs a lower number: see the Limits section of the reference page.


## T-023 · 2026-12-03 · a small message of arrays whose elements take no octet exhausts the heap

- **Symptom**: a message of 20 012 octets (a list of 2000 arrays of 65 536 `true`) sent to a server with `-Xmx256m` ends in `OutOfMemoryError` in the reader thread. Before authentication, a `sasl-init` frame of 470 octets makes the decoder allocate 36 MiB before it refuses it.
- **Minimal repro**: `HostileInputTest.manyArraysOfElementsWithoutWidthAreRefused` (about 1 KiB of input, 6.5 million elements, accepted). The heap and allocation figures come from a separate program.
- **Cause**: `AmqpDecoder.MAX_ELEMENTS_WITHOUT_WIDTH` bounded one array; nothing bounded the elements of one decoded value.
- **Status**: **fixed**. The limit of 65 536 is now a budget that a decoder shares with the decoders of its nested compound values, so it covers a whole value, and all the sections of a message (`AmqpMessage.decode` reads them with one decoder). Tests: `HostileInputTest` (many, nested, at the limit) and `AmqpMessageTest.theLimitOnElementsWithoutWidthCountsThoseOfEverySection`. The heap and allocation figures were not measured again.


## T-024 · 2026-12-03 · an array of nulls makes the decoder throw NullPointerException

- **Symptom**: the octets `e0 02 01 40` (an array of one null) throw `NullPointerException` instead of a value or `AmqpDecodeException`. Over the network the server logs "a defect while serving an AMQP client" and closes with `amqp:internal-error`.
- **Minimal repro**: `HostileInputTest.anArrayOfNullsIsRead`. The seeded mutations did not find it.
- **Cause**: confirmed, the compact constructor of `AmqpArray` called `List.copyOf`, which refuses null elements.
- **Status**: **fixed** (2026-12-03). An array of nulls is read, not refused: null is a type an array can have, and the encoder already wrote one. `AmqpArray` keeps an unmodifiable copy that holds nulls when its element type is `NULL`; the other element types still refuse null. Tests: `AmqpTypesTest.anArrayOfNulls`, `onlyAnArrayOfNullsHoldsNull`, `anArrayKeepsItsOwnCopyOfItsNulls`.


## T-025 · 2026-12-03 · a map message with an empty key makes the codec throw IllegalArgumentException

- **Symptom**: `JmsMessageCodec.toJms` threw `IllegalArgumentException` ("a map entry name must not be null or empty") for an `amqp-value` map with the key `""`. Over a socket, the server then closed the connection instead of rejecting the message.
- **Minimal repro**: `JmsMessageCodecTest.aMapBodyWithAnEmptyKeyIsRefusedAsUndecodable`, and `TassisServerTest.aMapMessageWithAnEmptyKeyIsRejectedAndTheConnectionStays`.
- **Cause**: `JmsMessageCodec.toJms` turns only `JMSException` into `AmqpDecodeException`; `MapMessage.setObject` throws the unchecked exception.
- **Status**: **fixed** (2026-12-03). The codec refuses an entry whose name is empty with `AmqpDecodeException`, so the transfer is rejected with `amqp:decode-error` and the connection stays. A key that is not a string and whose text is empty (an empty symbol) is covered too. A review of the other calls `toJms` makes with decoded data found no other unchecked exception.


## T-026 · 2026-12-03 · a time to live above about 49.7 days breaks sending, and loses messages

- **Symptom**: through the network, `send` with a time to live of 60 days throws `IllegalArgumentException: 5184000000 is not a uint`. A message sent in the JVM with that time to live and received by a network client is not delivered: the server logs "a message could not be written for AMQP: it is dropped" and settles it. No hostile peer is needed.
- **Minimal repro**: `NetworkClientTest.aMessageThatLivesSixtyDaysIsSentThroughTheNetwork` and `aMessageThatLivesSixtyDaysIsDeliveredToANetworkClient`. Found by a seeded mutation of valid messages, read then written again (seed 20261206, round 40).
- **Cause hypothesis**: `JmsMessageCodec.toAmqp` puts `expiration - timestamp` into the `ttl` of the header, a uint, through `UInt.of`.
- **Status**: **fixed**: `JmsMessageCodec.toAmqp` leaves the `ttl` of the header out when it does
  not fit in a uint; `absolute-expiry-time`, written in all cases, says when the message expires
  (`NetworkClientTest.aMessageThatLivesSixtyDays*`, in clear and over TLS).

## T-027 · 2026-12-03 · sequence numbers and credit do not wrap at 2^32

- **Symptom**: a sending link attached with `initial-delivery-count` 0xFFFFFFFF, or a session begun with `next-outgoing-id` 0xFFFFFFFF, gets `amqp:internal-error` at the first flow that follows a transfer. So does a flow with `delivery-count` and `link-credit` both 0xFFFFFFFF and `echo`. A receiver that grants 0xFFFFFFFF with `drain`, then 10 with `drain`, gets no second answer and its link stops delivering.
- **Minimal repro**: `TassisServerTest.theDeliveryCountOfASendingLinkWraps`, `theTransferIdOfASessionWraps`, `aHugeCreditIsEchoedAsAUint`, `aHugeCreditThatIsDrainedTwiceIsAnsweredTwice`.
- **Cause**: the counters were `long` incremented without a modulus and credit and session window were computed without serial number arithmetic (RFC 1982); `UInt.of` then threw. The client (`AmqpBrokerConnection`) did the same arithmetic, and both ends looked up the delivery-ids of a disposition with a numeric `subMap`, which refuses a range that crosses the wrap.
- **Status**: **fixed**: `SerialNumbers` holds the arithmetic (sum modulo 2^32, what remains of a credit or window, ranges of delivery-ids across the wrap), used by the server and the client. `SerialNumbersTest` covers the wrapped ranges; the wrap of the delivery-id and the wraps on the client side have no end-to-end test, since neither end can be told where to start its own counter, and no scripted broker exists for the client.


## T-028 · 2026-12-03 · a disposition whose last is below its first is an internal error

- **Symptom**: `disposition(role=receiver, first=5, last=1)` closes the connection with `amqp:internal-error`.
- **Minimal repro**: `TassisServerTest.aDispositionWhoseRangeIsBackwardsIsNotAnInternalError`.
- **Cause**: `AmqpConnection.disposition` passes the bounds to `TreeMap.subMap`, which throws `IllegalArgumentException`. A range that wraps at 2^32 did the same.
- **Status**: **fixed**: a last below first is read as a serial number (RFC 1982): a range that wraps past 0xFFFFFFFF names both its ends, a range backwards names nothing and is ignored. `TassisServerTest.aDispositionWhoseRangeIsBackwardsIsNotAnInternalError`, `aDispositionWhoseRangeWrapsNamesWhatIsInIt`.


## T-029 · 2026-12-03 · an empty address on a sending link is an internal error

- **Symptom**: a transfer on a sending link whose target address is `""` closes the connection with `amqp:internal-error`.
- **Minimal repro**: `TassisServerTest.anEmptyAddressOfASendingLinkIsRefused`.
- **Cause**: `attachIncoming` accepted the address; `store` then called `new TassisQueue("")`, which throws `IllegalArgumentException`. `attachOutgoing` accepted it too: a consumer, a browser or a subscriber was attached to a destination no message can reach.
- **Status**: **fixed**. `attach` now refuses a link whose address is `""` with `amqp:invalid-field`, on both sides; the connection and the session go on. The anonymous relay already rejected a message whose `to` is empty (`anEmptyToOfARelayedMessageIsRejected`).


## T-030 · 2026-12-03 · an aborted transfer that says more is not discarded

- **Symptom**: after `transfer(more=true)` and `transfer(more=true, aborted=true)`, the octets of the abandoned delivery stay, and the next message of the link is appended to them: the outcome names delivery 0 and the new message is not received as sent.
- **Minimal repro**: `TassisServerTest.anAbortedTransferThatStillSaysMoreIsDiscarded` (§2.7.5, `aborted`).
- **Cause hypothesis**: `AmqpConnection.transfer` returns on `more` before it looks at `aborted`.
- **Status**: **fixed**. `aborted` now takes precedence over `more`: the delivery is discarded and its payload ignored. The client had the same defect and also did not count an aborted delivery against its link credit; both are fixed (`ClientReassemblyTest.anAbortedTransferThatStillSaysMoreIsDiscardedAndUsesItsCredit`).


## T-031 · 2026-12-03 · a continuation transfer with another delivery-id is accepted

- **Symptom**: the second frame of a delivery names delivery 2 where the first named 1: the message is accepted, where §2.7.5 says it is an error.
- **Minimal repro**: `TassisServerTest.aContinuationWithAnotherDeliveryIdIsRefused`.
- **Cause hypothesis**: `AmqpConnection.transfer` reads `delivery-id` on the first frame only.
- **Status**: **fixed**. The server closes the connection with `amqp:not-allowed`; a continuation may still omit `delivery-id`. The client had the same defect and now ends the connection (`ClientReassemblyTest.aContinuationWithAnotherDeliveryIdEndsTheConnection`).


## T-032 · 2026-12-03 · a non-terminal delivery state gives the message back while the client holds it

- **Symptom**: `disposition(settled=false, state=received)` puts the delivery back in its queue: another consumer may take it while the first client still processes it.
- **Minimal repro**: `TassisServerTest.aNonTerminalStateLeavesTheDeliveryUnsettled` (§3.4.1). An unsettled disposition without a state did the same.
- **Cause**: the `default` branch of the switch in `AmqpConnection.disposition` redelivers, whatever `settled` says.
- **Status**: **fixed**: an unsettled disposition without a state, or with `received`, leaves the deliveries unsettled; a settled one still gives them back. `TassisServerTest.aNonTerminalStateLeavesTheDeliveryUnsettled`, `anUnsettledDispositionWithoutAStateLeavesTheDeliveryUnsettled`.


## T-033 · 2026-12-03 · a max-frame-size below 512 is answered by close without open

- **Symptom**: the first frame the server sends after the AMQP header is `close`; no `open` precedes it.
- **Minimal repro**: `TassisServerTest.aMaxFrameSizeBelowTheMinimumIsRefusedAfterAnOpen` (§2.4.1: "each peer MUST send an open frame before sending any other frames"). Minor: the condition (`amqp:invalid-field`) is right.
- **Cause**: `end` sent `close` as soon as the AMQP header was sent, whether or not `open` had been. The same held for every failure before the server's `open`: a first frame that is not `open` or not on channel 0, a first frame that cannot be decoded, an internal error while claiming the client identifier.
- **Fix**: `end` sends the server's `open` first when none was sent, with the `amqp:connection-establishment-failed` property, as the refusal of a client identifier in use already did.
- **Status**: **fixed**. Tests in `TassisServerTest`: the one above, `anOpenOnAnotherChannelIsRefusedAfterAnOpen`, `anUndecodableFirstFrameIsRefusedAfterAnOpen`, and the begin-before-open case of `aFrameOutOfPlaceEndsTheConnectionWithTheReason`. The internal-error path has no test of its own.

## T-040 · 2026-12-03 · a network client unsubscribes while it still holds a message of the subscription

- **Symptom**: `unsubscribe` succeeds although a consumed message is not acknowledged, or is in a pending transaction; the in-VM broker refuses with `JMSException`, and so does a `TassisServer` for Qpid JMS. The subscription is deleted, so a later rollback or recover cannot bring the message back.
- **Minimal repro**: `NetworkEdgeSemanticsTest.unsubscribeIsRefusedWhileAMessageIsNotAcknowledged` and `...IsInAPendingTransaction`: durable consumer, receive, close the consumer, `unsubscribe`.
- **Cause**: `AmqpBrokerConnection.unsubscribe` calls `detachDeferred` first: it detaches the closed link with what it still holds, so the broker has the delivery back before it checks (`checkNothingHeld`).
- **Status**: fixed 2026-12-04 (issue #24). The client refuses before it detaches anything, while a closed consumer's link still has deliveries to settle. A consumer replaced by another on the same subscription is T-053.

## T-041 · 2026-12-03 · `JMSDeliveryTime` is 0 for a message that crossed the network without a delay

- **Symptom**: The consumer reads 0; the in-VM broker gives the time of the send (§3.4.13). Seen on every route through AMQP.
- **Minimal repro**: `NetworkEdgeSemanticsTest.deliveryTimeReachesTheConsumerWithoutADelay`.
- **Cause** (established): the codec writes `x-opt-delivery-time` only when there is a delay (the Qpid JMS convention) and had no default when reading. The read now takes the timestamp. The broker also no longer holds back a message whose delivery time is not after its timestamp, so that a sender whose clock is ahead does not delay its messages by that default.
- **Status**: fixed (issue #26); `NetworkEdgeSemanticsTest.deliveryTimeReachesTheConsumerWithoutADelay` and its neighbours.

## T-042 · 2026-12-03 · a correlation identifier set as bytes is corrupted over the network

- **Symptom**: `{FF, 00, 80}` is received as `EF BF BD 00 EF BF BD`. A binary correlation-id sent by Qpid JMS is read as the text `ID:AMQP_BINARY:FF0080`, and its bytes are those of that text.
- **Minimal repro**: `NetworkEdgeSemanticsTest.correlationIdBytesAreKept`.
- **Cause** (established): the codec only read and wrote the string form. Octets that are not the UTF-8 form of a text of the application now travel as an AMQP binary, and a binary is read with both its octets and its `ID:AMQP_BINARY:` text.
- **Status**: fixed (issue #26); `NetworkEdgeSemanticsTest.correlationIdBytesAreKept` and its neighbours.

## T-043 · 2026-12-03 · a temporary reply-to loses its temporary nature over the network

- **Symptom**: `getJMSReplyTo()` is a plain `TassisQueue` (or `TassisTopic`), so another connection may consume the temporary queue (§6.2.2). In the JVM the same program is refused.
- **Minimal repro**: `NetworkEdgeSemanticsTest.aTemporaryReplyToStaysTemporary`.
- **Cause** (established): the codec ignored the temporary kinds of `x-opt-jms-reply-to`. A reply-to of those kinds is now read as a `TemporaryQueue` or `TemporaryTopic`, which only the connection that created it consumes from. The check is the client's, as in the JVM. **Still open, to be decided**: `session.createQueue(temporaryName)` lets any connection consume a temporary queue, in the JVM and over the network, and the server does not check the owner of a temporary destination when a link attaches to it. `JMSDestination` of a message received by the network is still a plain destination.
- **Status**: fixed (issue #26); `NetworkEdgeSemanticsTest.aTemporaryReplyToStaysTemporary` and its neighbours.

## T-044 · 2026-12-03 · a resent message browses as redelivered

- **Symptom**: A message received twice, then sent to another queue, is browsed there with `JMSRedelivered` true and `JMSXDeliveryCount` 2, in the JVM and over the network. A receive shows false and 1.
- **Minimal repro**: `EdgeSemanticsTest.browsingAResentMessageDoesNotShowThePreviousDeliveries`.
- **Cause**: established. `Messages.snapshot`, the copy a send stores or encodes, kept `redelivered` and `JMSXDeliveryCount` of the received message; only a delivery overwrote them, and a browse is not one. Over the network the client also wrote the count into the AMQP header (`delivery-count`), and the server kept whatever count a peer sent.
- **Status**: fixed (2026-12-04). `TassisMessage.markSent()` clears both, called on the copy a send takes (in the JVM and in the network client) and by the server on every message a peer transfers to it. Tests: `EdgeSemanticsTest` (browse, transacted and not), `NetworkEdgeSemanticsTest` (browse, and a delivery count sent by a raw peer). Issue #28.

## T-045 · 2026-12-03 · selectors treat -0.0 as smaller than 0, and NaN as equal to itself and greater than any number

- **Symptom**: `x = 0` rejects -0.0 and `x < 0` accepts it; `nan > 1000` and `nan = nan` are true. Artemis's answers were the same in the same probe, so this is a reading of §3.8.1.1 (Java numeric promotion) to confirm.
- **Minimal repro**: `EdgeSemanticsTest.negativeZeroEqualsZero`, `notANumberIsNeitherEqualNorGreater`.
- **Cause**: `Expression.Comparison` ordered approximate numbers with `Double.compare`, a total order, instead of the Java operators.
- **Status**: **fixed** (issue #29): the Java operators decide, so -0.0 equals 0 and NaN is unordered (only `<>` is true), even though Artemis answered otherwise. `EdgeSemanticsTest.notANumberOrdersWithNothing` covers the neighbouring cases.

## T-046 · 2026-12-03 · hexadecimal and octal literals with the sign bit set are refused

- **Symptom**: `0xFFFFFFFFFFFFFFFF`, `0x8000000000000000` and `01777777777777777777777`, valid Java `long` literals, give `InvalidSelectorException`. Low severity; Artemis was not tried on these three.
- **Minimal repro**: `EdgeSemanticsTest.hexadecimalAndOctalLiteralsCoverTheWholeLong`.
- **Cause**: `SelectorParser.number` used `Long.parseLong`, signed, for radix 16 and 8.
- **Status**: **fixed** (issue #29): hexadecimal and octal literals are parsed as 64 unsigned bits, then negated if signed, as Java does. `EdgeSemanticsTest.signedHexadecimalAndOctalLiteralsFollowJava`, `literalsBeyondALongAreRefused`.

## T-047 · 2026-12-03 · Qpid JMS cannot read an object message without an object

- **Symptom**: `getObject()` throws `MessageFormatException: Failed to read object` when a Tassis client or the in-VM broker sent a null object.
- **Minimal repro**: `NullObjectInteropTest` (profile `interop`).
- **Cause**: `toAmqp` wrote an empty data section. Qpid JMS reads no body section as no object, but deserializes any data section it receives, an empty one included; for `null` it writes the serialized form (`AC ED 00 05 70`).
- **Fix**: `JmsMessageCodec` writes that form for a message without an object, and reads it, an empty data section (earlier Tassis) or no body as no object, without deserializing anything. Tests: `NullObjectInteropTest`, `TassisClientAgainstArtemisTest`, `JmsMessageCodecTest`. A client of an earlier version keeps the five octets, which its `getObject()` deserializes to `null` (by code reading, not run).
- **Status**: fixed 2026-12-04. Issue #27.

## T-048 · 2026-12-03 · long credentials work in the JVM and throw `IllegalArgumentException` over the network

- **Symptom**: A 255-octet name and password (RFC 4616 §2), or a password of 600 characters, accepted by `addUser`, give `IllegalArgumentException: a frame of 555 octets, when the peer accepts 512 at most` from `createContext`. Also: `addUser` accepts a name or password holding U+0000, which SASL PLAIN cannot carry (refused as a wrong password; probe only, no test).
- **Minimal repro**: `NetworkEdgeSemanticsTest.credentialsTooLongForASaslFrameAreRefused`.
- **Cause**: `AmqpBrokerConnection.authenticate` encoded `sasl-init` with a maximum of 512 octets, and let the `IllegalArgumentException` of the encoder out. The limit itself is AMQP's: part 5, §5.3.1, a SASL frame is at most MIN-MAX-FRAME-SIZE, which nothing negotiates.
- **Fix**: the limit is kept by decision; the client refuses credentials that do not fit with a `JMSSecurityException`, and the usage page documents the limit (476 octets for name and password, less the length of the host name). Two values of 255 octets (RFC 4616 §2) therefore stay refused over the network. `addUser` is unchanged: a name or a password holding U+0000 is accepted by it and rejected over the network, now documented.
- **Status**: fixed 2026-12-04 (refusal; limit accepted). Issue #30.

## T-049 · 2026-12-03 · `setClientID` on a network connection fails and kills it after a password change

- **Symptom**: An open, unused connection whose user changed password: `setClientID` throws `JMSSecurityException`, and later calls that need the broker fail with `the connection is closed`. In the JVM it succeeds.
- **Minimal repro**: `NetworkEdgeSemanticsTest.setClientIdAfterAPasswordChangeIsRefusedAndClosesTheConnection`.
- **Cause hypothesis**: `claimClientId` disconnects and authenticates again; both the new attempt and the fallback `establish(null)` use the old password.
- **Analysis (2026-12-04)**: AMQP names a connection by the `container-id` of its one `open`, so an authenticated connection cannot be given an identifier afterwards without a Tassis convention. Delaying `open` until the first use would keep the authentication made at `createConnection`, but a `TassisServer` gives a client 10 s to open (by code reading, not tried). Keeping the first connection until the second one is accepted would not kill it, but `setClientID` would still throw `JMSSecurityException`.
- **Status**: accepted limit, by decision (2026-12-04); not fixed. Documented in the usage page; the test states the behaviour. Issue #30.

## T-050 · 2026-12-03 · the pool keeps lending connections for credentials the broker now refuses

- **Symptom**: After a password change or `removeUser`, `pool.createContext(user, oldPassword)` succeeds, in the JVM and over the network, until the connection ages out (30 minutes by default, or longer while it is lent). The usage page says a wrong password is refused as without a pool.
- **Minimal repro**: `PoolEdgeSemanticsTest.aPasswordThatNoLongerHoldsIsRefused`.
- **Cause**: credentials are checked when a connection is opened only (`Users.check`, SASL), and the pool lent a kept connection of the same name and password without asking anything. The same held for a connection without credentials once the broker was secured, or after `allowAnonymous(false)`.
- **Fix**: for the broker of the JVM, the pool lends a kept connection only if `BrokerConnection.credentialsStillAccepted()`, a test `Users.check` returns, without authentication. Tests: `PoolEdgeSemanticsTest`.
- **Accepted limit**: over the network, a `TassisServer` included, the pool does not check the credentials again: only `pool.maxLifetime` bounds the delay. A check by one round trip per borrow was written and dropped by decision before merge (BENCH-20261204-01): the server is meant mostly for tests, and the check was not worth its cost.
- **Status**: fixed 2026-12-04 for the broker of the JVM; network limit accepted by decision. Issue #31.

## T-051 · 2026-12-03 · a very long pool duration overflows

- **Symptom**: `pool.idleTimeout=P200000D` (likewise the three other durations) is accepted by the settings, then `build()` throws `ArithmeticException: long overflow`. Low severity.
- **Minimal repro**: `PoolEdgeSemanticsTest.aVeryLongDurationDoesNotOverflow`.
- **Cause** (confirmed): `Duration.toNanos()` in the constructor of `TassisConnectionPool`, for the four durations, set by URL, by key or on the builder.
- **Fix**: accepted rather than refused, as the settings take any duration from zero up. The constructor converts with `TimeUnit.NANOSECONDS.convert`, which saturates: past about 292 years a duration counts as `Long.MAX_VALUE` nanoseconds. One a `Duration` cannot hold was already refused as a setting.
- **Status**: fixed 2026-12-04. Issue #32; `PoolEdgeSemanticsTest`.

## T-052 · 2026-12-03 · a context first used in a `@PreDestroy` is never closed

- **Symptom**: A request bean that first calls its injected `JMSContext` in `@PreDestroy` leaves a connection open: its temporary queue outlives the request. With a pooled factory this would hold a place for ever (inferred, not tested).
- **Minimal repro**: `PreDestroyContextTest` (bean `app.Farewell`).
- **Cause hypothesis**: `RequestContexts` is then created while the request context is being destroyed, and its own `@PreDestroy` never runs. Possibly Vauban's request context rather than Tassis: not isolated.
- **Status**: open, reproduced; not fixed. Issue #25; its test is disabled.

## T-053 · 2026-12-04 · over the network, replacing a durable consumer gives back what the session still holds

- **Symptom**: a message is received and not acknowledged, the consumer is closed, the same durable subscription is created again and closed: `unsubscribe` succeeds and the message is lost. The in-VM broker refuses.
- **Minimal repro**: `NetworkEdgeSemanticsTest.unsubscribeIsRefusedAfterTheHoldingConsumerWasReplaced`.
- **Cause**: `AmqpBrokerConnection.subscribe` detaches the closed link of the same name (the new link takes that name), so the broker has the delivery back and the client no longer counts it. A later acknowledge or commit of that message by the session did nothing either (tests: the message came back). The same detach hit a durable link when a non-durable shared subscription of the same name was created, and the links of a shared durable subscription.
- **Status**: fixed 2026-12-04. A closed link that still has deliveries to settle is no longer detached: another consumer of an unshared subscription takes it over (same handle, nothing sent), another consumer of a shared one leaves it where it is, and changing a durable subscription that holds a message is refused, as in the JVM. Client only: no convention of Tassis, nothing a third-party broker has to know.

## T-054 · 2026-12-04 · over the network, a commit that took effect is reported as rolled back

- **Symptom**: the connection is lost after the broker has read the commit and before the client has its answer: `commit` throws `TransactionRolledBackException` ("the transaction was rolled back: the connection ... is lost") while the broker committed. An application that does the work again sends it twice. Seen with Artemis (one send; two sends and a receipt; a plain broker stop) and with `TassisServer.close()`, in clear and over TLS. Apache Qpid JMS, on the same fault, throws `IllegalStateException` (connection failed) and claims no rollback.
- **Minimal repro**: `ArtemisCutTest.aCommitOfOneSendThatTookEffectIsNotReportedAsRolledBack`, `ArtemisCutTest.aCommitWhoseDischargeAnswerIsLostIsNotReportedAsRolledBack`. Under load: `ArtemisStopTest` (3 of the 4 commits reported rolled back were there, 5 runs of 5), `TassisServerFaultsTest.whatTheClientsWereToldHoldsAfterTheServerClosed` (1 run of 5).
- **Cause** (established by reading): `TassisSession.commit` turns every `JMSException` of `BrokerConnection.commit` into `TransactionRolledBackException`; `AmqpBrokerConnection.commit` does not tell a refusal of the broker from an answer that never came.
- **Status**: fixed 2026-12-04. A commit that was asked for and not answered throws a plain `JMSException` ("the outcome of the commit is unknown"); `TransactionRolledBackException` is kept for what cannot have been committed. `ClientCommitOutcomeTest` and the interop tests above.

## T-055 · 2026-12-04 · over the network, a commit of receipts only succeeds though the broker never got it

- **Symptom**: a transacted session receives a message and commits, with nothing to send; the connection is cut before the acknowledgement reaches the broker: `commit` has returned normally, and the message is still in the queue, to be delivered again (§6.2.7). Seen with Artemis, in clear and over TLS. Apache Qpid JMS makes `commit` fail.
- **Minimal repro**: `ArtemisCutTest.aCommitOfReceiptsThatReturnsHasConsumedThem`.
- **Cause** (established by reading): with no send, `AmqpBrokerConnection.commit` only queues `accepted` dispositions and returns ("settling needs no transaction"): no transaction, nothing awaited.
- **Status**: fixed 2026-12-04. A commit of receipts is a local transaction, as in Qpid JMS, and returns once the broker answered its discharge: the commit waits for the broker, and a broker without AMQP transactions now refuses such a commit. The transaction of the next commit is declared right behind the discharge, so that a commit waits for one answer, not two; one declared more than a second ago is rolled back and declared anew (BENCH-20261204-05). `ClientCommitOutcomeTest`. `acknowledge()` behaves as before, in Tassis and in Qpid JMS, and §6.2.10 allows a redelivery after a failure.

## T-056 · 2026-12-04 · on a frozen connection, `receive(1000)` lasts two minutes

- **Symptom**: no octet goes either way and nothing is closed: `receive(1000)` and `receiveNoWait()` throw only after about 120 s, when the client gives the broker up (twice its idle time-out). `consumer.close()`, `session.close()` and `connection.close()` also return only then. Everything does end, and the exception listener is told. Apache Qpid JMS was also still blocked after 15 s, in `receive(1000)` and in `close()` (not measured further).
- **Minimal repro**: `ArtemisFreezeTest.aReceiveWithATimeoutDoesNotOutlastItByMuchOnAFrozenConnection`; durations in the output of `ArtemisFreezeTest.everyBlockingCallEndsOnAFrozenConnection`.
- **Cause** (established by reading): once out of time, `ReceiverLink.next` drains the link and waits for the answer with no deadline (`awaitQuietly`); `close` does the same, so the 5 s `CLOSE_TIME_OUT` is never reached.
- **Status**: fixed 2026-12-05. A broker is given 5 s to answer a drain, an echo and the detach of a link that is done with; what comes later is taken as it would have been. So `receive(1000)` ends within about 6 s on a frozen connection and `consumer.close()` within about 10 s. Deleting a temporary destination and `unsubscribe` still wait for the broker. `ClientSilentBrokerTest`.

## T-057 · 2026-12-04 · a consumer whose link the broker ends is dead in silence

- **Symptom**: the broker deletes the queue under a consumer: the blocked `receive()` returns null, every later `receive(2000)` returns null at once (a loop on it spins), a listener hears nothing more, even after the queue exists again, and the exception listener is not told. The reason the broker gave (`amqp:resource-deleted`) is lost. Apache Qpid JMS makes `receive` throw, names the reason, and told the exception listener in the listener case.
- **Minimal repro**: `ArtemisLimitsTest.aReceiveOnAQueueTheBrokerDeletesSaysSo`, `ArtemisLimitsTest.aListenerOnAQueueTheBrokerDeletesIsNotLeftInSilence`.
- **Cause** (established by reading): `AmqpBrokerConnection.detached` drops `detach.error()`; `ReceiverLink.next` returns null for a detached link as for a closed consumer. By reading only, no test: a link messages are sent by that the broker ends is never attached again, so every later send of the connection would fail.
- **Status**: fixed 2026-12-05. As Apache Qpid JMS does: every `receive` of an ended consumer throws a `jakarta.jms.IllegalStateException` with the broker's condition and description (error code: the condition), and the exception listener is told for a consumer that has a listener, the connection staying open. The link messages are sent by, and the coordinator link, are attached again by the next send or commit; what was under way when the broker ended them still fails. `ClientEndedLinkTest` and the interop tests above. Unchanged: a browser whose link the broker ends returns what it had received.

## T-067 · 2026-12-04 · a null object in the AMQP typed encoding of Qpid JMS is refused

- **Symptom**: an object message (`x-opt-jms-msg-type` 1) whose body is `amqp-value` null, which Qpid JMS writes for `null` when it uses AMQP types (read in `AmqpTypedObjectDelegate`), is refused by the codec: `AmqpDecodeException: a body of octets is made of data sections`.
- **Minimal repro**: `JmsMessageCodec.toJms` of such a message (temporary unit probe; not run with a Qpid JMS client).
- **Cause**: `JmsMessageCodec.body` reads an object message from a binary or from data sections only.
- **Confirmed (2026-12-04)**: with Qpid JMS 2.11.0, switched to AMQP types by reflection in a temporary interop probe (not committed), `send` of an object message without an object to a `TassisServer` failed with `amqp:decode-error`.
- **Fix**: a body that is one `amqp-value` null is read as no object; it then travels as the serialized null (T-047). Nothing is deserialized. Test: `JmsMessageCodecTest`. The probe passed after the fix. Other values of the typed encoding (a string, a map, a list) are not covered by this entry.
- **Status**: fixed 2026-12-04.

## T-068 · 2026-12-05 · the Tassis client cannot connect to IBM MQ

- **Symptom**: with `tassis:amqp://` naming an IBM MQ 10.0.1.0 queue manager, creating the connection fails: `the broker at localhost:5674 does not let a client send by a link without an address (ANONYMOUS-RELAY)`. Nothing can be sent or received.
- **Minimal repro**: a queue manager with its AMQP channel started and a user allowed to use a queue; `new` context from `-Dtassis.server=amqp://<host>:<port>`, then send a text message. Run by hand from a Vidocq application with an injected `JMSContext`; no test in the repository. The same sends and receives succeed against Artemis, and Apache Qpid JMS 2.10.0 sends and receives on the same IBM MQ queue.
- **Cause**: IBM MQ does not offer the `ANONYMOUS-RELAY` capability, which the client requires of any broker (documented in `usage.adoc`, "A broker that is not Tassis").
- **Hypothesis for a fix**: attach one sending link per destination when the capability is missing. Not tried; other differences with IBM MQ may show after it.
- **Status**: open, reproduced; not fixed. A limit known by design until now, which keeps IBM MQ out of reach.

## T-069 · 2026-12-05 · a selector the broker ignores is not reported: the consumer gets every message

- **Symptom**: on RabbitMQ 4, a consumer created with `color = 'blue'` receives the message whose `color` is `red`. Nothing is thrown or logged.
- **Minimal repro**: send two messages with `color` `red` then `blue` to an empty queue, create a consumer with the selector `color = 'blue'`, receive. Run by hand with `tassis:amqp://` and the address `/queues/<name>`; no test in the repository. Artemis, ActiveMQ Classic and Qpid Broker-J apply the selector. Apache Qpid JMS gets `red` from RabbitMQ too.
- **Cause**: RabbitMQ does not apply the selector filter. The client puts it in the source of its `attach` (`AmqpBrokerConnection`) and, by a search of the code, never reads which filters the broker's answer kept (AMQP 1.0 §3.5.1).
- **Hypothesis for a fix**: refuse the consumer when the answered source lacks the filter asked for. Not tried; what RabbitMQ answers there has not been captured.
- **Status**: open, reproduced; not fixed.

## T-070 · 2026-12-05 · no authentication in clear with Qpid Broker-J as configured by default

- **Symptom**: on Qpid Broker-J 10.1.1, creating a context with a user and a password fails: `the broker offers no way to give it a user name and a password`.
- **Minimal repro**: a Broker-J with its initial configuration, `createContext("guest", "guest")` on `tassis:amqp://`. Run by hand; no test in the repository. Apache Qpid JMS gets past authentication on the same broker. With `secureOnlyMechanisms: []` on the authentication provider, which allows `PLAIN` in clear, Tassis passes queue, selector, local transaction, topic and temporary queue.
- **Cause** (established by reading): the client knows the SASL mechanisms `PLAIN` and `ANONYMOUS` only (`Conventions`). By hypothesis, Broker-J offers in clear only mechanisms such as `CRAM-MD5` and `SCRAM`; the list sent over AMQP has not been captured.
- **Hypothesis for a fix**: add `SCRAM-SHA-256`. Not tried. `amqps` may be enough too, not tried.
- **Status**: open, reproduced; not fixed.

## T-071 · 2026-12-05 · against RabbitMQ, no transaction of several sends and no topic subscription

- **Symptom**: on RabbitMQ 4, a commit of two sends throws `TransactionRolledBackRuntimeException: the transaction was rolled back: Transactions not supported`; a consumer on a topic named `/exchanges/amq.topic/<key>` is refused (`amqp_address_v1_not_permitted`). A commit of one send, with nothing consumed, succeeds because it needs no AMQP transaction, so the limit shows only at run time.
- **Minimal repro**: a transacted context, two `send`, `commit`. Run by hand; no test in the repository.
- **Cause**: RabbitMQ refuses the transaction coordinator link; Apache Qpid JMS is refused too, for transactions and for topics. For the topic, Tassis uses the topic name as the source address; whether another address form would work has not been tried.
- **Status**: open; a limit of the broker for transactions, not established for topics. Tassis could say so in `usage.adoc`, "A broker that is not Tassis".
