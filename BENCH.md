# BENCH.md — Tassis

JMH performance numbers. Entry format: `date · hardware/JVM · exact command ·
raw results · delta vs previous run`. No performance numbers elsewhere (README, commit)
without a corresponding entry here.

The benchmarks are in `tassis-bench`, behind the `bench` profile; the Javadoc of each says
which question it answers, and `Rig` who is behind the name of a provider.

**How to read them.**

- **The machine is a desktop under WSL2**, not a quiet server: an interval smaller than the
  error printed beside it means nothing, and no conclusion below rests on one.
- **The callers are the threads of JMH, platform threads.** What Tassis starts itself
  (listeners, the server, the pool) runs on virtual threads, as in an application.
- **A send does not mean the same thing everywhere.** Messages are non-persistent. Tassis
  returns from `send` when the broker has the message, in the JVM and through the network
  alike. The client of Artemis and Qpid JMS return before the broker answered. This favours
  them where many messages are sent in a row (`ListenerBench`), and matters little where a
  message is received before the next is sent.
- **Artemis keeps nothing on disk and checks no user**, as Tassis does. Everything else is
  what each provider does by default, unless the entry says otherwise.

---

## BENCH-20261204-05 — a commit of receipts with its transaction declared ahead (T-055)

- **Date**: 2026-12-04
- **Commit**: `2a954b9` (before) and the fix of T-054 and T-055 with the declare sent behind
  the discharge, on top of it (after)
- **Machine, JVM**: as BENCH-20261204-03.
- **Exact command**, one jar for each, alternately, twice, no other build running at the start
  or the end of a run:
  ```bash
  ./mvnw -ntp -B -q -Pbench -pl tassis-bench -am clean verify -DskipTests   # Maven 3.9.16
  java -jar <jar>.jar ListenerBench -p provider=tassis-amqp,tassis-ahead -p mode=auto,transacted -prof gc
  ```
- **Results**, before, first run:
  ```
  Benchmark                                     (mode)    (provider)   Mode  Cnt      Score     Error   Units
  ListenerBench.deliver                           auto   tassis-amqp  thrpt   10   4783.683 ± 136.646   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm        auto   tassis-amqp  thrpt   10  28225.639 ± 671.931    B/op
  ListenerBench.deliver                           auto  tassis-ahead  thrpt   10   4606.055 ± 157.948   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm        auto  tassis-ahead  thrpt   10  26519.684 ± 670.283    B/op
  ListenerBench.deliver                     transacted   tassis-amqp  thrpt   10   4678.623 ± 176.583   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm  transacted   tassis-amqp  thrpt   10  28228.317 ± 659.861    B/op
  ListenerBench.deliver                     transacted  tassis-ahead  thrpt   10   4517.604 ± 105.906   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm  transacted  tassis-ahead  thrpt   10  26103.285 ±  21.701    B/op
  ```
- **Results**, after, first run:
  ```
  Benchmark                                     (mode)    (provider)   Mode  Cnt      Score      Error   Units
  ListenerBench.deliver                           auto   tassis-amqp  thrpt   10   4793.883 ±  100.525   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm        auto   tassis-amqp  thrpt   10  28193.871 ±  721.156    B/op
  ListenerBench.deliver                           auto  tassis-ahead  thrpt   10   4525.641 ±  126.053   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm        auto  tassis-ahead  thrpt   10  26122.969 ±   10.335    B/op
  ListenerBench.deliver                     transacted   tassis-amqp  thrpt   10   2363.134 ±  149.129   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm  transacted   tassis-amqp  thrpt   10  40978.608 ± 1109.781    B/op
  ListenerBench.deliver                     transacted  tassis-ahead  thrpt   10   4617.193 ±  107.910   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm  transacted  tassis-ahead  thrpt   10  38107.765 ±  308.661    B/op
  ```
- **Results**, before, second run:
  ```
  Benchmark                                     (mode)    (provider)   Mode  Cnt      Score     Error   Units
  ListenerBench.deliver                           auto   tassis-amqp  thrpt   10   4834.807 ±  99.517   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm        auto   tassis-amqp  thrpt   10  27740.666 ±  78.186    B/op
  ListenerBench.deliver                           auto  tassis-ahead  thrpt   10   4610.306 ± 161.768   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm        auto  tassis-ahead  thrpt   10  26131.185 ±  52.585    B/op
  ListenerBench.deliver                     transacted   tassis-amqp  thrpt   10   4700.899 ± 152.187   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm  transacted   tassis-amqp  thrpt   10  28251.322 ± 786.341    B/op
  ListenerBench.deliver                     transacted  tassis-ahead  thrpt   10   4535.836 ± 120.329   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm  transacted  tassis-ahead  thrpt   10  26894.171 ±  12.502    B/op
  ```
- **Results**, after, second run:
  ```
  Benchmark                                     (mode)    (provider)   Mode  Cnt      Score      Error   Units
  ListenerBench.deliver                           auto   tassis-amqp  thrpt   10   4797.841 ±  132.122   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm        auto   tassis-amqp  thrpt   10  28569.828 ±  123.109    B/op
  ListenerBench.deliver                           auto  tassis-ahead  thrpt   10   4603.835 ±  139.091   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm        auto  tassis-ahead  thrpt   10  26516.721 ±  598.969    B/op
  ListenerBench.deliver                     transacted   tassis-amqp  thrpt   10   2416.010 ±   54.225   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm  transacted   tassis-amqp  thrpt   10  40961.568 ± 1086.849    B/op
  ListenerBench.deliver                     transacted  tassis-ahead  thrpt   10   4547.495 ±  168.701   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm  transacted  tassis-ahead  thrpt   10  39389.022 ±  325.390    B/op
  ```
- **Comparison**, messages a second, mode `transacted`, first and second run; the first fix is
  that of BENCH-20261204-03.

  | Client | before T-055 | first fix | declared ahead |
  |---|---|---|---|
  | Tassis | 4 679 / 4 701 | 1 305 / 1 511 | 2 363 / 2 416 |
  | Tassis, fetching ahead | 4 518 / 4 536 | 2 399 / 2 489 | 4 617 / 4 547 |

- **Reading**: fetching ahead, nothing is lost: the sender limits the rate again. Without, the
  client receives half as many: a commit waits for the broker, and then for the next message.
  `auto` is within the errors in every run.
- **Allocation**: a transacted message allocates 41 kB instead of 28 kB (38 to 39 kB instead
  of 26 to 27 kB fetching ahead).

---

## BENCH-20261204-04 — where a commit of receipts spends its time, and two prototypes (T-055)

- **Date**: 2026-12-04
- **Commit**: the fix of T-054 and T-055 on top of `2a954b9`, with throwaway changes that are
  **not committed**: timers around the steps of `commitInTransaction`, in all three jars.
- **Machine, JVM**: as BENCH-20261204-03.
- **Jars**: `after` is the fix; `ahead` sends the declare of the next transaction once the
  discharge is answered; `piped` sends it right behind the discharge, before the answer.
- **Exact command**:
  ```bash
  java -jar <jar>.jar ListenerBench -p provider=tassis-amqp,tassis-ahead -p mode=transacted
  ```
  The timers alone were read first with the `after` code and `-f 1`.
- **Time of the steps**, microseconds a commit, `after` code, `-f 1`:
  ```
  provider=tassis-amqp   commits=31200 declare=212us dispositions=12us discharge=203us
  provider=tassis-ahead  commits=50100 declare=203us dispositions=13us discharge=195us
  ```
- **Results**, messages a second (`thrpt`, 10 measures), first and second run:

  | Jar | tassis-amqp | tassis-ahead |
  |---|---|---|
  | `after`, with `ahead` | 1561 ± 36 / 1549 ± 38 | 2485 ± 61 / 2472 ± 61 |
  | `ahead` | 2240 ± 191 / 2255 ± 50 | 2513 ± 42 / 2404 ± 153 |
  | `after`, with `piped` | 1563 ± 42 | 2503 ± 71 |
  | `piped` | 2315 ± 66 / 2317 ± 67 | 4478 ± 43 / 4391 ± 215 |

- **Reading**: a commit waited for two answers of about 200 us each. `piped` waits for one.
  Fetching ahead it is back to the figures from before the fix (BENCH-20261204-03: 3 967 and
  4 503), where the sender limits the rate. Not fetching ahead it stays about half of them.

---

## BENCH-20261204-03 — what a commit of receipts costs through the network (T-055)

- **Date**: 2026-12-04
- **Commit**: `2a954b9` (before) and the fix of T-054 and T-055 on top of it (after)
- **JVM**: Temurin 25+36-LTS, default flags
- **Hardware**: AMD Ryzen 7 5800X (8 cores, 16 threads), 16 GB given to WSL2
- **OS**: Ubuntu 20.04.6 LTS under WSL2, Linux 5.15.167.4
- **Why**: since the fix, a commit that holds receipts only is a local transaction of AMQP,
  declared and discharged, and waits for the broker; before, it sent dispositions and returned.
- **Exact command**, one jar for each commit, run alone, before and after alternately, twice:
  ```bash
  ./mvnw -ntp -B -Pbench -pl tassis-bench -am clean verify -DskipTests   # Maven 3.9.16
  java -jar benchmarks.jar ListenerBench -p provider=tassis-amqp,tassis-ahead,qpid-tassis \
      -p mode=auto,transacted -prof gc
  ```
- **Results**, before, first run:
  ```
  Benchmark                                     (mode)    (provider)   Mode  Cnt      Score      Error   Units
  ListenerBench.deliver                           auto   tassis-amqp  thrpt   10   4734.858 ±  159.617   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm        auto   tassis-amqp  thrpt   10  28220.603 ±  686.557    B/op
  ListenerBench.deliver                           auto  tassis-ahead  thrpt   10   4647.427 ±  128.243   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm        auto  tassis-ahead  thrpt   10  26090.869 ±   77.401    B/op
  ListenerBench.deliver                           auto   qpid-tassis  thrpt   10  26993.710 ± 3611.606   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm        auto   qpid-tassis  thrpt   10  17756.756 ±  270.456    B/op
  ListenerBench.deliver                     transacted   tassis-amqp  thrpt   10   4529.365 ±  255.493   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm  transacted   tassis-amqp  thrpt   10  28250.519 ±  709.191    B/op
  ListenerBench.deliver                     transacted  tassis-ahead  thrpt   10   3966.726 ±  830.972   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm  transacted  tassis-ahead  thrpt   10  26924.480 ±   23.275    B/op
  ListenerBench.deliver                     transacted   qpid-tassis  thrpt   10   3566.471 ±  192.477   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm  transacted   qpid-tassis  thrpt   10  25636.380 ±  124.366    B/op
  ```
- **Results**, after, first run:
  ```
  Benchmark                                     (mode)    (provider)   Mode  Cnt      Score      Error   Units
  ListenerBench.deliver                           auto   tassis-amqp  thrpt   10   4776.522 ±  130.325   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm        auto   tassis-amqp  thrpt   10  27765.728 ±   39.020    B/op
  ListenerBench.deliver                           auto  tassis-ahead  thrpt   10   4227.659 ±  560.939   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm        auto  tassis-ahead  thrpt   10  26171.931 ±   53.369    B/op
  ListenerBench.deliver                           auto   qpid-tassis  thrpt   10  24799.189 ± 3671.895   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm        auto   qpid-tassis  thrpt   10  17549.334 ±   24.999    B/op
  ListenerBench.deliver                     transacted   tassis-amqp  thrpt   10   1304.925 ±  139.838   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm  transacted   tassis-amqp  thrpt   10  43033.492 ±   75.284    B/op
  ListenerBench.deliver                     transacted  tassis-ahead  thrpt   10   2399.003 ±  273.339   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm  transacted  tassis-ahead  thrpt   10  39981.478 ± 1154.421    B/op
  ListenerBench.deliver                     transacted   qpid-tassis  thrpt   10   3657.951 ±  165.357   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm  transacted   qpid-tassis  thrpt   10  25513.435 ±  175.880    B/op
  ```
- **Results**, before, second run:
  ```
  Benchmark                                     (mode)    (provider)   Mode  Cnt      Score      Error   Units
  ListenerBench.deliver                           auto   tassis-amqp  thrpt   10   4649.895 ±   99.310   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm        auto   tassis-amqp  thrpt   10  28202.713 ±  660.499    B/op
  ListenerBench.deliver                           auto  tassis-ahead  thrpt   10   4454.590 ±  161.407   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm        auto  tassis-ahead  thrpt   10  26095.389 ±  109.137    B/op
  ListenerBench.deliver                           auto   qpid-tassis  thrpt   10  27504.963 ± 1674.074   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm        auto   qpid-tassis  thrpt   10  17734.452 ±  296.461    B/op
  ListenerBench.deliver                     transacted   tassis-amqp  thrpt   10   4621.683 ±  273.552   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm  transacted   tassis-amqp  thrpt   10  27694.455 ±   77.419    B/op
  ListenerBench.deliver                     transacted  tassis-ahead  thrpt   10   4502.874 ±   97.320   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm  transacted  tassis-ahead  thrpt   10  26917.198 ±   39.460    B/op
  ListenerBench.deliver                     transacted   qpid-tassis  thrpt   10   3660.755 ±  140.040   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm  transacted   qpid-tassis  thrpt   10  25583.643 ±   78.614    B/op
  ```
- **Results**, after, second run:
  ```
  Benchmark                                     (mode)    (provider)   Mode  Cnt      Score      Error   Units
  ListenerBench.deliver                           auto   tassis-amqp  thrpt   10   4705.422 ±  138.650   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm        auto   tassis-amqp  thrpt   10  28138.726 ±  708.751    B/op
  ListenerBench.deliver                           auto  tassis-ahead  thrpt   10   4509.277 ±  128.574   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm        auto  tassis-ahead  thrpt   10  26537.974 ±  633.566    B/op
  ListenerBench.deliver                           auto   qpid-tassis  thrpt   10  24932.270 ± 3839.387   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm        auto   qpid-tassis  thrpt   10  17700.290 ±  280.385    B/op
  ListenerBench.deliver                     transacted   tassis-amqp  thrpt   10   1510.592 ±   75.682   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm  transacted   tassis-amqp  thrpt   10  43003.695 ±   34.258    B/op
  ListenerBench.deliver                     transacted  tassis-ahead  thrpt   10   2489.051 ±   39.862   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm  transacted  tassis-ahead  thrpt   10  40057.305 ± 1036.922    B/op
  ListenerBench.deliver                     transacted   qpid-tassis  thrpt   10   3555.285 ±  114.655   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm  transacted   qpid-tassis  thrpt   10  25599.703 ±   59.548    B/op
  ```
- **Comparison**, messages a second, first and second run. The fix does not touch the
  server, so `auto` and `qpid-tassis` are the controls.

  | Client | mode | before | after | |
  |---|---|---|---|---|
  | Tassis | transacted | 4 529 / 4 622 | 1 305 / 1 511 | 3 to 3.5 times slower |
  | Tassis, fetching ahead | transacted | 3 967 / 4 503 | 2 399 / 2 489 | 40 to 45 % slower |
  | Tassis | auto | 4 735 / 4 650 | 4 777 / 4 705 | within the errors |
  | Tassis, fetching ahead | auto | 4 647 / 4 455 | 4 228 / 4 509 | within the errors |
  | Qpid JMS | transacted | 3 566 / 3 661 | 3 658 / 3 555 | within the errors |
  | Qpid JMS | auto | 26 994 / 27 505 | 24 799 / 24 932 | within the errors of each run |

- **Allocation**: a transacted message allocates 43 kB instead of 28 kB (40 kB instead of
  27 kB fetching ahead).
- **After the fix the Tassis client commits more slowly than Qpid JMS** (1 300 to 1 500
  against 3 600), both in a transaction. Likely cause, not established: Tassis waits for the
  transaction to be declared and then for it to be discharged, inside each `commit()`.

---

## BENCH-20261204-02 — the pool asks the network nothing again (T-050)

- **Date**: 2026-12-04
- **Commit**: `4dbcc7c` (`origin/main`) and `cad1a72` (the fix of T-050 for the broker of the
  JVM only)
- **JVM**: Temurin 25+36-LTS, default flags
- **Hardware**: AMD Ryzen 7 5800X (8 cores, 16 threads), 16 GB given to WSL2
- **OS**: Ubuntu 20.04.6 LTS under WSL2, Linux 5.15.167.4
- **Why**: to confirm that the cost of BENCH-20261204-01 is gone with the round trip.
- **Exact command**, one jar for each commit, run alone, main and branch alternately, twice:
  ```bash
  ./mvnw -ntp -B -Pbench -pl tassis-bench -am clean verify -DskipTests   # Maven 3.9.16
  java -jar benchmarks.jar PoolBench -p broker=network -prof gc
  ```
- **Results** (`PoolBench.openAndClose`, broker=network, mode ss, 20 measures a line):
  ```
  jar     run  source        Score       Error  Units      Alloc
  main    1    direct     1279.128  ±  47.093  us/op    85470 B/op
  main    1    pooled       10.960  ±   2.884  us/op      972 B/op
  branch  1    direct     1290.276  ±  54.730  us/op    85194 B/op
  branch  1    pooled       10.124  ±   3.693  us/op      941 B/op
  main    2    direct     1294.107  ±  53.524  us/op    85479 B/op
  main    2    pooled       10.150  ±   3.076  us/op      956 B/op
  branch  2    direct     1301.470  ±  64.292  us/op    85509 B/op
  branch  2    pooled       10.214  ±   3.232  us/op      964 B/op
  ```
- **Delta**: none beyond the errors between the two jars. A pooled borrow takes 10.1 to 10.2 µs
  on the branch and 10.2 to 11.0 µs on `origin/main`, against 325 to 332 µs with the round trip
  (BENCH-20261204-01).

---

## BENCH-20261204-01 — asking a Tassis server before lending a kept connection (T-050)

> **The approach measured here was dropped before merge** (T-050): the pool asks a broker of
> the network nothing (BENCH-20261204-02). The figures of the branch below are not those of
> any release.

- **Date**: 2026-12-04
- **Commit**: `4dbcc7c` (`origin/main`) and `1247176` (the fix of T-050)
- **JVM**: Temurin 25+36-LTS, default flags
- **Hardware**: AMD Ryzen 7 5800X (8 cores, 16 threads), 16 GB given to WSL2
- **OS**: Ubuntu 20.04.6 LTS under WSL2, Linux 5.15.167.4
- **Why**: the pool now asks a Tassis server, in one round trip, whether the credentials of a
  kept connection are still accepted.
- **Exact command**, one jar for each commit, run alone, main and branch alternately, twice:
  ```bash
  ./mvnw -ntp -B -Pbench -pl tassis-bench -am clean verify -DskipTests   # Maven 3.9.16
  java -jar benchmarks.jar PoolBench -p broker=network -prof gc
  ```
- **Results** (`PoolBench.openAndClose`, broker=network, mode ss, 20 measures a line):
  ```
  jar     run  source        Score       Error  Units      Alloc
  main    1    direct     1261.280  ±  50.829  us/op    85498 B/op
  main    1    pooled       10.411  ±   2.947  us/op      958 B/op
  branch  1    direct     1253.963  ±  48.407  us/op    85699 B/op
  branch  1    pooled      325.084  ±  15.747  us/op     7219 B/op
  main    2    direct     1255.600  ±  63.507  us/op    85292 B/op
  main    2    pooled        9.503  ±   2.225  us/op      950 B/op
  branch  2    direct     1249.937  ±  54.485  us/op    85675 B/op
  branch  2    pooled      332.424  ±  13.199  us/op     7216 B/op
  ```
- **Delta**: borrowing a kept connection and giving it back goes from 9.5–10.4 µs to
  325–332 µs, about 320 µs more (31 to 35 times as long), and from about 950 to 7 220 B/op.
  Opening a connection without a pool is unchanged within the errors (1 250–1 261 µs): the pool
  is now about 3.8 times cheaper than no pool on the loopback, where it was over 100 times
  cheaper. Against the earlier entry (7.6 µs pooled, 1 038 µs direct), `origin/main`
  itself measures higher today: compare the two jars of this entry only.
- **Not measured**: the broker of the JVM, and a network with real latency, where the added
  time is one round trip of that network.

---

## BENCH-20261013-02 — XA costs an ordinary session nothing (M13-1)

- **Date**: 2026-10-13
- **Commit**: the commit of M13-1 (branch `feat/m13-1-xa-resource`), and `b98d762` before it
- **JVM**: Temurin 25+36-LTS, default flags
- **Hardware**: AMD Ryzen 7 5800X (8 cores, 16 threads), 16 GB given to WSL2
- **OS**: Ubuntu 20.04.6 LTS under WSL2, Linux 5.15.167.4
- **Why**: M13-1 puts a test on the path of every send and of every receive of a session
  (`TassisSession.send`, `delivered`), and makes `TassisSession` a class with a subclass. The
  question is whether a session that is not one of a distributed transaction pays for it.
  Nothing here measures XA itself.
- **Exact command**, on the jar of each commit. First series, `b98d762` then M13-1:
  ```bash
  ./mvnw -ntp -Pbench -pl tassis-bench -am verify        # Maven 3.9.16
  java -jar tassis-bench/target/benchmarks.jar 'RoundTripBench|ListenerBench' \
      -p provider=tassis-vm -p mode=auto -prof gc
  ```
  Second series, in the other order, M13-1 then `b98d762`:
  ```bash
  java -jar tassis-bench/target/benchmarks.jar RoundTripBench -p provider=tassis-vm -prof gc
  ```
- **Results**, first series, before (`b98d762`):
  ```
  Benchmark                                    (mode)  (provider)  (size)   Mode  Cnt        Score       Error   Units
  ListenerBench.deliver                          auto   tassis-vm     N/A  thrpt   10   455547.483 ± 21451.188   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm       auto   tassis-vm     N/A  thrpt   10     2137.229 ±    14.553    B/op
  RoundTripBench.roundTrip                        N/A   tassis-vm     100  thrpt   10  2882863.942 ± 91666.740   ops/s
  RoundTripBench.roundTrip:gc.alloc.rate.norm     N/A   tassis-vm     100  thrpt   10     2080.001 ±     0.001    B/op
  RoundTripBench.roundTrip                        N/A   tassis-vm   10000  thrpt   10   195810.113 ±  3303.534   ops/s
  RoundTripBench.roundTrip:gc.alloc.rate.norm     N/A   tassis-vm   10000  thrpt   10    41664.012 ±     0.001    B/op
  ```
  First series, after (M13-1):
  ```
  ListenerBench.deliver                          auto   tassis-vm     N/A  thrpt   10   473859.587 ±  30726.443   ops/s
  ListenerBench.deliver:gc.alloc.rate.norm       auto   tassis-vm     N/A  thrpt   10     2077.724 ±      1.325    B/op
  RoundTripBench.roundTrip                        N/A   tassis-vm     100  thrpt   10  2687757.183 ± 124779.394   ops/s
  RoundTripBench.roundTrip:gc.alloc.rate.norm     N/A   tassis-vm     100  thrpt   10     2032.001 ±      0.001    B/op
  RoundTripBench.roundTrip                        N/A   tassis-vm   10000  thrpt   10   185087.106 ±  12650.724   ops/s
  RoundTripBench.roundTrip:gc.alloc.rate.norm     N/A   tassis-vm   10000  thrpt   10    41616.013 ±      0.001    B/op
  ```
  Second series, after (M13-1), run first:
  ```
  RoundTripBench.roundTrip                      tassis-vm     100  thrpt   10  2854449.303 ± 110653.381   ops/s
  RoundTripBench.roundTrip:gc.alloc.rate.norm   tassis-vm     100  thrpt   10     2032.001 ±      0.001    B/op
  RoundTripBench.roundTrip                      tassis-vm   10000  thrpt   10   196519.458 ±   7666.644   ops/s
  RoundTripBench.roundTrip:gc.alloc.rate.norm   tassis-vm   10000  thrpt   10    41628.012 ±     19.124    B/op
  ```
  Second series, before (`b98d762`), run second:
  ```
  RoundTripBench.roundTrip                      tassis-vm     100  thrpt   10  2851067.345 ± 71112.780   ops/s
  RoundTripBench.roundTrip:gc.alloc.rate.norm   tassis-vm     100  thrpt   10     2080.001 ±     0.001    B/op
  RoundTripBench.roundTrip                      tassis-vm   10000  thrpt   10   192057.941 ±  3859.472   ops/s
  RoundTripBench.roundTrip:gc.alloc.rate.norm   tassis-vm   10000  thrpt   10    41664.012 ±     0.001    B/op
  ```
- **Comparison with the previous run**, operations a second:

  | Benchmark, in the JVM | series | before | after | |
  |---|---|---|---|---|
  | `RoundTripBench`, 100 bytes | first | 2 883 000 | 2 688 000 | 7 % slower, the intervals barely touch |
  | `RoundTripBench`, 100 bytes | second | 2 851 000 | 2 854 000 | the same |
  | `RoundTripBench`, 10 kB | first | 195 800 | 185 100 | within the errors |
  | `RoundTripBench`, 10 kB | second | 192 100 | 196 500 | within the errors |
  | `ListenerBench` | first | 455 500 | 473 900 | within the errors |

- **Nothing changed for an ordinary session.** The first series showed the round trip of 100
  bytes 7 % slower, with the jar of M13-1 run second; run first, in the second series, it is
  as fast as the other to a thousandth. The gap of the first series is the machine, not the
  code, and no conclusion rests on it.
- **A message allocates 48 bytes less**, in every run of both series (2 032 against 2 080 for
  100 bytes). The cause was not looked for.

---

## BENCH-20261013-01 — The AMQP code copies a body a few times, not dozens (M12-5)

- **Date**: 2026-10-13
- **Commit**: the commit of M12-5 (branch `feat/m12-5-amqp-allocation`), and `37441a9` before it
- **JVM**: Temurin 25+36-LTS, default flags
- **Hardware**: AMD Ryzen 7 5800X (8 cores, 16 threads), 16 GB given to WSL2
- **OS**: Ubuntu 20.04.6 LTS under WSL2, Linux 5.15.167.4
- **Exact command** (17 min each), on the jar of each commit, one after the other:
  ```bash
  ./mvnw -ntp -Pbench -pl tassis-bench -am verify        # Maven 3.9.16
  java -jar tassis-bench/target/benchmarks.jar 'RoundTripBench|DrainBench|ListenerBench' \
      -p provider=tassis-vm,tassis-amqp,tassis-ahead,qpid-tassis,tassis-artemis \
      -p mode=auto -p client=tassis-1,tassis-1000 -prof gc -rf json
  ```
  What was looked for first, with the same jar and `-prof jfr` on `RoundTripBench` for
  `tassis-amqp`, is where the allocation came from: the samples of `jdk.ObjectAllocationSample`
  by call site.
- **Results**, before (`37441a9`):
  ```
  Benchmark                 (parameters)                         Mode  Cnt        Score        Error  Units   Alloc
  ListenerBench.deliver     mode=auto provider=tassis-vm        thrpt   10   490734.855  ± 39172.788  ops/s    2167  B/op
  ListenerBench.deliver     mode=auto provider=tassis-amqp      thrpt   10     5327.839    ± 216.963  ops/s   37830  B/op
  ListenerBench.deliver     mode=auto provider=tassis-ahead     thrpt   10     5116.525    ± 126.217  ops/s   36165  B/op
  ListenerBench.deliver     mode=auto provider=qpid-tassis      thrpt   10    32872.601   ± 1029.522  ops/s   22762  B/op
  ListenerBench.deliver     mode=auto provider=tassis-artemis   thrpt   10     4150.396    ± 119.907  ops/s   23215  B/op
  RoundTripBench.roundTrip  provider=tassis-vm size=100         thrpt   10  3043109.806  ± 43105.915  ops/s    2112  B/op
  RoundTripBench.roundTrip  provider=tassis-vm size=10000       thrpt   10   148237.982   ± 3602.659  ops/s   61488  B/op
  RoundTripBench.roundTrip  provider=tassis-amqp size=100       thrpt   10     2567.021    ± 173.346  ops/s   37963  B/op
  RoundTripBench.roundTrip  provider=tassis-amqp size=10000     thrpt   10     2241.171     ± 65.181  ops/s  552920  B/op
  RoundTripBench.roundTrip  provider=tassis-ahead size=100      thrpt   10     5010.554    ± 174.983  ops/s   35499  B/op
  RoundTripBench.roundTrip  provider=tassis-ahead size=10000    thrpt   10     4046.660    ± 167.551  ops/s  550411  B/op
  RoundTripBench.roundTrip  provider=qpid-tassis size=100       thrpt   10     4537.531    ± 159.718  ops/s   22855  B/op
  RoundTripBench.roundTrip  provider=qpid-tassis size=10000     thrpt   10     4056.789    ± 107.903  ops/s  322948  B/op
  RoundTripBench.roundTrip  provider=tassis-artemis size=100    thrpt   10     2391.746    ± 112.497  ops/s   23566  B/op
  RoundTripBench.roundTrip  provider=tassis-artemis size=10000  thrpt   10     2183.389     ± 97.948  ops/s  305107  B/op
  DrainBench.drain          broker=tassis client=tassis-1          ss   20      193.050      ± 5.186  us/op   40264  B/op
  DrainBench.drain          broker=tassis client=tassis-1000       ss   20        7.529      ± 0.685  us/op   37785  B/op
  DrainBench.drain          broker=artemis client=tassis-1         ss   20      203.762      ± 6.069  us/op   26481  B/op
  DrainBench.drain          broker=artemis client=tassis-1000      ss   20        5.808      ± 0.309  us/op   24528  B/op
  ```
  and after:
  ```
  Benchmark                 (parameters)                         Mode  Cnt        Score        Error  Units   Alloc
  ListenerBench.deliver     mode=auto provider=tassis-vm        thrpt   10   438639.694  ± 24875.391  ops/s    2134  B/op
  ListenerBench.deliver     mode=auto provider=tassis-amqp      thrpt   10     5898.559    ± 198.595  ops/s   27364  B/op
  ListenerBench.deliver     mode=auto provider=tassis-ahead     thrpt   10     5760.111    ± 125.422  ops/s   25754  B/op
  ListenerBench.deliver     mode=auto provider=qpid-tassis      thrpt   10    36920.136   ± 1273.202  ops/s   17364  B/op
  ListenerBench.deliver     mode=auto provider=tassis-artemis   thrpt   10     4627.767     ± 88.235  ops/s   17898  B/op
  RoundTripBench.roundTrip  provider=tassis-vm size=100         thrpt   10  3128263.990  ± 98774.674  ops/s    2080  B/op
  RoundTripBench.roundTrip  provider=tassis-vm size=10000       thrpt   10   223264.329   ± 9374.387  ops/s   41664  B/op
  RoundTripBench.roundTrip  provider=tassis-amqp size=100       thrpt   10     2820.662    ± 115.435  ops/s   27877  B/op
  RoundTripBench.roundTrip  provider=tassis-amqp size=10000     thrpt   10     2486.935    ± 132.465  ops/s  195455  B/op
  RoundTripBench.roundTrip  provider=tassis-ahead size=100      thrpt   10     5233.492    ± 144.323  ops/s   24587  B/op
  RoundTripBench.roundTrip  provider=tassis-ahead size=10000    thrpt   10     4810.982    ± 285.593  ops/s  193363  B/op
  RoundTripBench.roundTrip  provider=qpid-tassis size=100       thrpt   10     4700.368    ± 152.075  ops/s   17769  B/op
  RoundTripBench.roundTrip  provider=qpid-tassis size=10000     thrpt   10     4419.640    ± 172.032  ops/s  149538  B/op
  RoundTripBench.roundTrip  provider=tassis-artemis size=100    thrpt   10     2422.475     ± 85.364  ops/s   18028  B/op
  RoundTripBench.roundTrip  provider=tassis-artemis size=10000  thrpt   10     2363.406    ± 126.427  ops/s  120870  B/op
  DrainBench.drain          broker=tassis client=tassis-1          ss   20      185.912      ± 6.012  us/op   28901  B/op
  DrainBench.drain          broker=tassis client=tassis-1000       ss   20        5.799      ± 0.264  us/op   26298  B/op
  DrainBench.drain          broker=artemis client=tassis-1         ss   20      194.517      ± 2.887  us/op   20169  B/op
  DrainBench.drain          broker=artemis client=tassis-1000      ss   20        5.478      ± 0.313  us/op   18230  B/op
  ```
- **Comparison with the previous run**, what the whole JVM allocates for a message sent and
  received (`RoundTripBench`, client and broker together):

  | Client and broker | body | before | after | |
  |---|---|---|---|---|
  | Tassis client, Tassis server | 100 bytes | 38.0 kB | 27.9 kB | **−27 %** |
  | Tassis client, Tassis server | 10 kB | 552.9 kB | 195.5 kB | **−65 %** |
  | Tassis client fetching ahead, Tassis server | 10 kB | 550.4 kB | 193.4 kB | **−65 %** |
  | Qpid JMS, Tassis server | 100 bytes | 22.9 kB | 17.8 kB | **−22 %** |
  | Qpid JMS, Tassis server | 10 kB | 322.9 kB | 149.5 kB | **−54 %** |
  | Tassis client, Artemis | 10 kB | 305.1 kB | 120.9 kB | **−60 %** |
  | Tassis, in the JVM | 10 kB | 61.5 kB | 41.7 kB | **−32 %** |

  and what it does in a second:

  | Benchmark | before | after | |
  |---|---|---|---|
  | `RoundTripBench`, Tassis client and server, 10 kB | 2 241 | 2 487 | **11 % faster** |
  | `RoundTripBench`, fetching ahead, 10 kB | 4 047 | 4 811 | **19 % faster** |
  | `RoundTripBench`, in the JVM, 10 kB | 148 200 | 223 300 | **51 % faster** |
  | `RoundTripBench`, Tassis client and server, 100 bytes | 2 567 | 2 821 | 10 % faster, at the edge of the errors |
  | `ListenerBench`, Tassis client and server | 5 328 | 5 899 | **11 % faster** |
  | `RoundTripBench`, in the JVM, 100 bytes | 3 043 000 | 3 128 000 | within the errors |
  | `ListenerBench`, in the JVM | 490 700 | 438 600 | within the errors, which are wide there |

**What the figures say.**

- **A body was copied some fifty times on its way and is copied some twenty.** For 10 kB
  sent and received through a Tassis server, 553 kB were allocated and 195 kB are. What went
  is the copy a `Binary` made each time it was built and each time it was read, the stream a
  message of one frame was put together in, and the arrays that grew under the encoder.
- **A small message gains less**: 38 kB to 28 kB. What it costs is not its body but its
  shape: a decoder for each list, a map for each section, an array for each list encoded.
  Qpid JMS and Artemis carry the same message for 9 kB between them
  (BENCH-20261012-03), and Tassis is still three times that.
- **The broker of the JVM gains too**, on large bodies: a message copied for a delivery is
  copied once, into an array of its size.

## BENCH-20261012-06 — Delayed messages are kept aside (M12-4)

- **Date**: 2026-10-12, in the evening
- **Commit**: the commit of M12-4 (branch `feat/m12-4-delayed-aside`), and `64a2c6e` before it
- **JVM**: Temurin 25+36-LTS, default flags
- **Hardware**: AMD Ryzen 7 5800X (8 cores, 16 threads), 16 GB given to WSL2
- **OS**: Ubuntu 20.04.6 LTS under WSL2, Linux 5.15.167.4
- **Exact command** (6 min each), on the jar of each commit, one after the other:
  ```bash
  ./mvnw -ntp -Pbench -pl tassis-bench -am verify        # Maven 3.9.16
  java -jar tassis-bench/target/benchmarks.jar 'BacklogBench|RoundTripBench|IdleWaitersBench' \
      -p provider=tassis-vm -prof gc -rf json
  ```
  The previous commit is measured again, not read from an earlier entry: by the evening the
  machine did everything some 10 % slower than in the morning, that commit included
  (`RoundTripBench` 2 870 000 ops/s where BENCH-20261012-04 has 3 332 000).
- **Results**, before (`64a2c6e`):
  ```
  Benchmark                   (parameters)    Mode  Cnt        Score         Error  Units  Alloc
  BacklogBench.roundTrip      delayed=0      thrpt   10  3103511.626  ± 100787.390  ops/s   2112  B/op
  BacklogBench.roundTrip      delayed=1000   thrpt   10   169311.450   ± 10614.209  ops/s   2176  B/op
  BacklogBench.roundTrip      delayed=10000  thrpt   10     9783.451    ± 1605.814  ops/s   2260  B/op
  IdleWaitersBench.roundTrip  waiters=0      thrpt   10  2928571.205   ± 79186.916  ops/s   2112  B/op
  IdleWaitersBench.roundTrip  waiters=100    thrpt   10  2804529.483   ± 54083.217  ops/s   2112  B/op
  IdleWaitersBench.roundTrip  waiters=1000   thrpt   10  2804218.745   ± 82172.987  ops/s   2112  B/op
  RoundTripBench.roundTrip    size=100       thrpt   10  2869560.977   ± 85262.936  ops/s   2112  B/op
  RoundTripBench.roundTrip    size=10000     thrpt   10   126798.904    ± 4886.837  ops/s  61488  B/op
  ```
  and after:
  ```
  Benchmark                   (parameters)    Mode  Cnt        Score         Error  Units  Alloc
  BacklogBench.roundTrip      delayed=0      thrpt   10  2783166.817   ± 54667.570  ops/s   2112  B/op
  BacklogBench.roundTrip      delayed=1000   thrpt   10  2489641.099  ± 154485.924  ops/s   2160  B/op
  BacklogBench.roundTrip      delayed=10000  thrpt   10  2248870.717   ± 53612.152  ops/s   2200  B/op
  IdleWaitersBench.roundTrip  waiters=0      thrpt   10  2879593.765   ± 83122.779  ops/s   2112  B/op
  IdleWaitersBench.roundTrip  waiters=100    thrpt   10  2857572.940   ± 87975.006  ops/s   2112  B/op
  IdleWaitersBench.roundTrip  waiters=1000   thrpt   10  2789677.366   ± 73208.751  ops/s   2112  B/op
  RoundTripBench.roundTrip    size=100       thrpt   10  2775334.024  ± 109826.069  ops/s   2112  B/op
  RoundTripBench.roundTrip    size=10000     thrpt   10   131147.538    ± 5465.855  ops/s  61488  B/op
  ```
- **Comparison with the previous run**, in round trips a second:

  | Benchmark | before | after | |
  |---|---|---|---|
  | `BacklogBench`, 1 000 delayed messages ahead | 169 000 | 2 490 000 | **14.7× faster** |
  | `BacklogBench`, 10 000 delayed messages ahead | 9 800 | 2 249 000 | **230× faster** |
  | `RoundTripBench`, 100 bytes | 2 870 000 | 2 775 000 | within the errors |
  | `RoundTripBench`, 10 kB | 126 800 | 131 100 | within the errors |
  | `IdleWaitersBench`, 1 000 waiting | 2 804 000 | 2 790 000 | within the errors |

  A queue no longer pays for the delayed messages it holds: with ten thousand of them it does
  2.2 million round trips a second, for 2.8 million with none. What is left of the difference
  is the set they are kept in, larger and deeper.

  One line reads lower and is not: `BacklogBench` with no delayed message, 2 783 000 for
  3 104 000. It is the first benchmark of its run, and does what `RoundTripBench` and
  `IdleWaitersBench` with nobody waiting do, which the same run of the same commit has at
  2 870 000 and 2 929 000. Run again alone, one commit after the other, three times
  (`BacklogBench -p provider=tassis-vm -p delayed=0`): 2 749 000, 2 764 000 and 2 767 000
  before, 2 870 000, 2 717 000 and 2 744 000 after. The two do the same.

  A first version of the change did cost something, 6 % of a round trip: it read the clock
  for each message sent, to know whether it was delayed. The broker now reads it only for a
  message stamped later than the last time a receive read it.

## BENCH-20261012-05 — The client fetches ahead when told to (M12-3)

- **Date**: 2026-10-12
- **Commit**: the commit of M12-3 (branch `feat/m12-3-fetch-ahead`)
- **JVM**: Temurin 25+36-LTS, default flags
- **Hardware**: AMD Ryzen 7 5800X (8 cores, 16 threads), 16 GB given to WSL2
- **OS**: Ubuntu 20.04.6 LTS under WSL2, Linux 5.15.167.4
- **Exact command** (21 min):
  ```bash
  ./mvnw -ntp -Pbench -pl tassis-bench -am verify        # Maven 3.9.16
  java -jar tassis-bench/target/benchmarks.jar 'DrainBench|RoundTripBench|ListenerBench|SessionBench' \
      -p provider=tassis-amqp,tassis-ahead,qpid-tassis -prof gc -rf json
  ```
  `tassis-amqp` is the Tassis client as it comes, one message at a time; `tassis-ahead` the
  same with `prefetch=1000`, the number Qpid JMS uses. In `DrainBench` the client is named with
  the number of messages it fetches ahead.
- **Results**:
  ```
  Benchmark         (broker)     (client)  Mode  Cnt    Score    Error  Units  Alloc
  DrainBench.drain    tassis     tassis-1    ss   20  182.824  ± 3.156  us/op  40280  B/op
  DrainBench.drain    tassis  tassis-1000    ss   20    6.339  ± 0.485  us/op  37782  B/op
  DrainBench.drain    tassis       qpid-1    ss   20  191.650  ± 2.196  us/op  24779  B/op
  DrainBench.drain    tassis    qpid-1000    ss   20    6.591  ± 0.338  us/op  23382  B/op
  DrainBench.drain   artemis     tassis-1    ss   20  190.684  ± 2.387  us/op  26471  B/op
  DrainBench.drain   artemis  tassis-1000    ss   20    5.562  ± 0.409  us/op  24545  B/op
  DrainBench.drain   artemis       qpid-1    ss   20  140.691  ± 2.854  us/op  10072  B/op
  DrainBench.drain   artemis    qpid-1000    ss   20    5.446  ± 0.246  us/op   9680  B/op

  Benchmark                   (provider)  (size)   Mode  Cnt     Score      Error  Units   Alloc
  RoundTripBench.roundTrip   tassis-amqp     100  thrpt   10  2785.505  ± 131.963  ops/s   38060  B/op
  RoundTripBench.roundTrip   tassis-amqp   10000  thrpt   10  2398.212   ± 76.154  ops/s  552872  B/op
  RoundTripBench.roundTrip  tassis-ahead     100  thrpt   10  5272.451  ± 135.586  ops/s   35452  B/op
  RoundTripBench.roundTrip  tassis-ahead   10000  thrpt   10  4314.485  ± 102.461  ops/s  550271  B/op
  RoundTripBench.roundTrip   qpid-tassis     100  thrpt   10  4745.281  ± 121.834  ops/s   22823  B/op
  RoundTripBench.roundTrip   qpid-tassis   10000  thrpt   10  4308.061  ± 116.471  ops/s  322866  B/op

  Benchmark                  (mode)    (provider)   Mode  Cnt      Score       Error  Units  Alloc
  ListenerBench.deliver        auto   tassis-amqp  thrpt   10   6087.423   ± 126.170  ops/s  37702  B/op
  ListenerBench.deliver        auto  tassis-ahead  thrpt   10   5891.508   ± 210.780  ops/s  36547  B/op
  ListenerBench.deliver        auto   qpid-tassis  thrpt   10  37693.552  ± 1039.030  ops/s  22744  B/op
  ListenerBench.deliver     dups-ok   tassis-amqp  thrpt   10   6038.902   ± 137.699  ops/s  37744  B/op
  ListenerBench.deliver     dups-ok  tassis-ahead  thrpt   10   5822.024   ± 148.729  ops/s  36093  B/op
  ListenerBench.deliver     dups-ok   qpid-tassis  thrpt   10  37479.992  ± 1187.017  ops/s  22555  B/op
  ListenerBench.deliver  transacted   tassis-amqp  thrpt   10   6025.682    ± 82.299  ops/s  37783  B/op
  ListenerBench.deliver  transacted  tassis-ahead  thrpt   10   5899.409    ± 94.440  ops/s  36129  B/op
  ListenerBench.deliver  transacted   qpid-tassis  thrpt   10   4732.247    ± 51.369  ops/s  30904  B/op

  Benchmark                           (provider)   Mode  Cnt     Score     Error  Units  Alloc
  SessionBench.sessionPerRoundTrip   tassis-amqp  thrpt   10  1334.232  ± 46.566  ops/s  51765  B/op
  SessionBench.sessionPerRoundTrip  tassis-ahead  thrpt   10  1085.999  ± 50.053  ops/s  57029  B/op
  SessionBench.sessionPerRoundTrip   qpid-tassis  thrpt   10   708.541  ± 62.232  ops/s  71680  B/op
  ```
- **Comparison with the previous run**: the Tassis client one at a time and Qpid JMS are
  where BENCH-20261012-03 and -04 had them (`DrainBench` 182.8 µs for 182.4; `RoundTripBench`
  2 786 and 4 745 ops/s for 2 771 and 4 748). What is new is the client told to fetch ahead,
  beside the same client one at a time:

  | Benchmark | one at a time | fetching ahead | | Qpid JMS |
  |---|---|---|---|---|
  | `DrainBench`, Tassis server, per message | 182.8 µs | 6.3 µs | **29× faster** | 6.6 µs |
  | `DrainBench`, Artemis, per message | 190.7 µs | 5.6 µs | **34× faster** | 5.4 µs |
  | `RoundTripBench`, 100 bytes | 2 786 ops/s | 5 272 ops/s | **1.9× faster** | 4 745 ops/s |
  | `RoundTripBench`, 10 kB | 2 398 ops/s | 4 314 ops/s | **1.8× faster** | 4 308 ops/s |
  | `ListenerBench`, automatic | 6 087 ops/s | 5 892 ops/s | within the errors | 37 694 ops/s |
  | `SessionBench` | 1 334 ops/s | 1 086 ops/s | **19 % slower** | 709 ops/s |

**What the figures say.**

- **Fetching ahead, the Tassis client receives as fast as Qpid JMS**, from a Tassis server
  and from Artemis: the gap BENCH-20261012-03 measured was the choice of one credit at a
  time, and nothing else.
- **A message sent and received takes half the time**: the credit is already with the broker
  when the message arrives, where one at a time it is asked for after.
- **Delivery to a listener does not move**, and stays six times under Qpid JMS. What that
  benchmark measures on the Tassis side is therefore not the receiving. It sends its hundred
  messages with the same client, which waits for the broker to answer each `send` where Qpid
  JMS does not: that is the likely cause, and it is not established.
- **A consumer opened and closed for each message costs more when it fetches ahead**: closing
  it gives back what it held, one exchange more. Fetching ahead is for consumers that last.

## BENCH-20261012-04 — A receive that waits is woken for its own queue only (M12-2)

- **Date**: 2026-10-12
- **Commit**: the commit of M12-2 (branch `feat/m12-2-waiting-receive`)
- **JVM**: Temurin 25+36-LTS, default flags
- **Hardware**: AMD Ryzen 7 5800X (8 cores, 16 threads), 16 GB given to WSL2
- **OS**: Ubuntu 20.04.6 LTS under WSL2, Linux 5.15.167.4
- **Exact command** (52 min):
  ```bash
  ./mvnw -ntp -Pbench -pl tassis-bench -am verify        # Maven 3.9.16
  java -jar tassis-bench/target/benchmarks.jar 'IdleWaitersBench|ContentionBench|RoundTripBench|BacklogBench|ListenerBench|SessionBench' \
      -p provider=tassis-vm,tassis-amqp,qpid-tassis -prof gc -rf json
  ```
  The broker is what changed, so what runs on a Tassis broker is run again, in the JVM and
  behind the server. `-p provider` gives the three providers to every benchmark, including
  three that declare only those of the JVM (`IdleWaitersBench`, `ContentionBench`,
  `BacklogBench`): their lines for the network are new, not a comparison. Four cases are
  missing because they cannot run: Qpid JMS on the shared queue of `ContentionBench` with two
  threads or more, where a consumer that fetches ahead holds the messages another waits for
  (the reason Artemis fetches nothing ahead in that benchmark).
- **Results**:
  ```
  Benchmark                    (provider)  (waiters)   Mode  Cnt        Score         Error  Units  Alloc
  IdleWaitersBench.roundTrip    tassis-vm          0  thrpt   10  3275181.056   ± 61734.462  ops/s   2112  B/op
  IdleWaitersBench.roundTrip    tassis-vm        100  thrpt   10  3185254.641  ± 111555.960  ops/s   2112  B/op
  IdleWaitersBench.roundTrip    tassis-vm       1000  thrpt   10  3187795.533   ± 76151.743  ops/s   2112  B/op
  IdleWaitersBench.roundTrip  tassis-amqp          0  thrpt   10     2784.106     ± 151.198  ops/s  37761  B/op
  IdleWaitersBench.roundTrip  tassis-amqp        100  thrpt   10     2752.541     ± 125.777  ops/s  37758  B/op
  IdleWaitersBench.roundTrip  tassis-amqp       1000  thrpt   10     2695.678      ± 89.272  ops/s  41006  B/op
  IdleWaitersBench.roundTrip  qpid-tassis          0  thrpt   10     4835.625     ± 117.666  ops/s  22656  B/op
  IdleWaitersBench.roundTrip  qpid-tassis        100  thrpt   10     4831.611     ± 115.509  ops/s  22552  B/op
  IdleWaitersBench.roundTrip  qpid-tassis       1000  thrpt   10     4730.168      ± 95.469  ops/s  22684  B/op

  Benchmark                   (provider)  (queues)   Mode  Cnt        Score        Error  Units  Alloc
  ContentionBench.threads01    tassis-vm       own  thrpt   10  3184206.250  ± 90227.285  ops/s   2096  B/op
  ContentionBench.threads01    tassis-vm    shared  thrpt   10  3289585.646  ± 65765.980  ops/s   2096  B/op
  ContentionBench.threads01  tassis-amqp       own  thrpt   10     2705.397    ± 131.830  ops/s  38111  B/op
  ContentionBench.threads01  tassis-amqp    shared  thrpt   10     2706.762    ± 120.463  ops/s  38080  B/op
  ContentionBench.threads01  qpid-tassis       own  thrpt   10     4531.213    ± 178.221  ops/s  22843  B/op
  ContentionBench.threads01  qpid-tassis    shared  thrpt   10     4493.612    ± 258.528  ops/s  22824  B/op
  ContentionBench.threads02    tassis-vm       own  thrpt   10  1962335.750  ± 36430.101  ops/s   2111  B/op
  ContentionBench.threads02    tassis-vm    shared  thrpt   10  1960900.126  ± 77981.198  ops/s   2109  B/op
  ContentionBench.threads02  tassis-amqp       own  thrpt   10     5509.786    ± 189.783  ops/s  38075  B/op
  ContentionBench.threads02  tassis-amqp    shared  thrpt   10     5538.143    ± 254.422  ops/s  38080  B/op
  ContentionBench.threads02  qpid-tassis       own  thrpt   10     9362.783    ± 204.359  ops/s  22902  B/op
  ContentionBench.threads04    tassis-vm       own  thrpt   10  1535364.681  ± 79456.130  ops/s   2097  B/op
  ContentionBench.threads04    tassis-vm    shared  thrpt   10  1364411.656  ± 55432.545  ops/s   2105  B/op
  ContentionBench.threads04  tassis-amqp       own  thrpt   10    11952.139    ± 308.497  ops/s  38122  B/op
  ContentionBench.threads04  tassis-amqp    shared  thrpt   10    11800.498    ± 432.416  ops/s  38138  B/op
  ContentionBench.threads04  qpid-tassis       own  thrpt   10    18085.264    ± 226.948  ops/s  23061  B/op
  ContentionBench.threads08    tassis-vm       own  thrpt   10  1465232.408  ± 38118.459  ops/s   2097  B/op
  ContentionBench.threads08    tassis-vm    shared  thrpt   10  1322928.878  ± 39312.279  ops/s   2097  B/op
  ContentionBench.threads08  tassis-amqp       own  thrpt   10    24166.050    ± 825.973  ops/s  38060  B/op
  ContentionBench.threads08  tassis-amqp    shared  thrpt   10    23903.031    ± 860.236  ops/s  38132  B/op
  ContentionBench.threads08  qpid-tassis       own  thrpt   10    32696.825   ± 2246.295  ops/s  22938  B/op
  ContentionBench.threads16    tassis-vm       own  thrpt   10  1499493.841  ± 32631.820  ops/s   2097  B/op
  ContentionBench.threads16    tassis-vm    shared  thrpt   10  1239066.842  ± 30827.983  ops/s   2098  B/op
  ContentionBench.threads16  tassis-amqp       own  thrpt   10    42787.603   ± 1609.237  ops/s  37984  B/op
  ContentionBench.threads16  tassis-amqp    shared  thrpt   10    41904.525   ± 2209.159  ops/s  38007  B/op
  ContentionBench.threads16  qpid-tassis       own  thrpt   10    54269.071   ± 1907.959  ops/s  22939  B/op

  Benchmark                  (provider)  (size)   Mode  Cnt        Score        Error  Units   Alloc
  RoundTripBench.roundTrip    tassis-vm     100  thrpt   10  3332394.169  ± 62264.908  ops/s    2112  B/op
  RoundTripBench.roundTrip    tassis-vm   10000  thrpt   10   170170.165   ± 1158.038  ops/s   61488  B/op
  RoundTripBench.roundTrip  tassis-amqp     100  thrpt   10     2783.996    ± 146.170  ops/s   38081  B/op
  RoundTripBench.roundTrip  tassis-amqp   10000  thrpt   10     2399.270    ± 100.746  ops/s  552831  B/op
  RoundTripBench.roundTrip  qpid-tassis     100  thrpt   10     4726.682    ± 153.655  ops/s   22845  B/op
  RoundTripBench.roundTrip  qpid-tassis   10000  thrpt   10     4336.141     ± 96.806  ops/s  322918  B/op

  Benchmark               (delayed)   (provider)   Mode  Cnt        Score        Error  Units  Alloc
  BacklogBench.roundTrip          0    tassis-vm  thrpt   10  3166652.867  ± 97027.208  ops/s   2112  B/op
  BacklogBench.roundTrip          0  tassis-amqp  thrpt   10     2604.978    ± 134.471  ops/s  37893  B/op
  BacklogBench.roundTrip          0  qpid-tassis  thrpt   10     4437.045    ± 169.735  ops/s  22727  B/op
  BacklogBench.roundTrip       1000    tassis-vm  thrpt   10   188087.508   ± 4555.549  ops/s   2224  B/op
  BacklogBench.roundTrip       1000  tassis-amqp  thrpt   10     2419.389    ± 138.154  ops/s  38781  B/op
  BacklogBench.roundTrip       1000  qpid-tassis  thrpt   10     4083.736    ± 222.315  ops/s  23400  B/op
  BacklogBench.roundTrip      10000    tassis-vm  thrpt   10    10808.972    ± 220.862  ops/s   2259  B/op
  BacklogBench.roundTrip      10000  tassis-amqp  thrpt   10     1976.274    ± 153.178  ops/s  38795  B/op
  BacklogBench.roundTrip      10000  qpid-tassis  thrpt   10     2807.610    ± 108.130  ops/s  23424  B/op

  Benchmark                  (mode)   (provider)   Mode  Cnt       Score        Error  Units  Alloc
  ListenerBench.deliver        auto    tassis-vm  thrpt   10  506339.246  ± 52763.530  ops/s   2160  B/op
  ListenerBench.deliver        auto  tassis-amqp  thrpt   10    5956.432     ± 69.499  ops/s  37766  B/op
  ListenerBench.deliver        auto  qpid-tassis  thrpt   10   36469.995   ± 1641.211  ops/s  22513  B/op
  ListenerBench.deliver     dups-ok    tassis-vm  thrpt   10  494759.597  ± 65504.412  ops/s   2161  B/op
  ListenerBench.deliver     dups-ok  tassis-amqp  thrpt   10    5929.206    ± 156.336  ops/s  37717  B/op
  ListenerBench.deliver     dups-ok  qpid-tassis  thrpt   10   37403.247   ± 1385.745  ops/s  22709  B/op
  ListenerBench.deliver  transacted    tassis-vm  thrpt   10  441015.599  ± 42571.757  ops/s   2356  B/op
  ListenerBench.deliver  transacted  tassis-amqp  thrpt   10    5956.092    ± 127.245  ops/s  37749  B/op
  ListenerBench.deliver  transacted  qpid-tassis  thrpt   10    4818.702    ± 103.582  ops/s  30951  B/op

  Benchmark                          (provider)   Mode  Cnt        Score        Error  Units  Alloc
  SessionBench.sessionPerRoundTrip    tassis-vm  thrpt   10  1949834.948  ± 63802.247  ops/s   2704  B/op
  SessionBench.sessionPerRoundTrip  tassis-amqp  thrpt   10     1323.058     ± 54.706  ops/s  51779  B/op
  SessionBench.sessionPerRoundTrip  qpid-tassis  thrpt   10      706.336     ± 56.612  ops/s  71619  B/op
  ```
- **Comparison with the previous run** (BENCH-20261012-03), in round trips a second:

  | Benchmark | before | after | |
  |---|---|---|---|
  | `IdleWaitersBench`, in the JVM, nobody waiting | 3 282 000 | 3 275 000 | within the error |
  | `IdleWaitersBench`, in the JVM, 100 waiting | 218 000 | 3 185 000 | **14.6× faster** |
  | `IdleWaitersBench`, in the JVM, 1 000 waiting | 18 200 | 3 188 000 | **175× faster** |
  | `RoundTripBench`, in the JVM, 100 bytes | 3 294 000 | 3 332 000 | within the error |
  | `ContentionBench`, in the JVM, 16 threads, own queues | 1 463 000 | 1 499 000 | within the error |
  | `ContentionBench`, in the JVM, 16 threads, shared queue | 1 242 000 | 1 239 000 | within the error |
  | `RoundTripBench`, Qpid JMS → Tassis server | 4 748 | 4 727 | within the error |
  | `ListenerBench`, Qpid JMS → Tassis server, automatic | 37 887 | 36 470 | within the error |

  Consumers that wait on other queues no longer cost anything: the throughput is the same
  with a thousand of them as with none. Nothing else moved, in the JVM or behind the server,
  `ContentionBench` included: several threads on one lock were not held back by the wake-ups,
  but by the lock.

  One line reads lower than before and is not: `ListenerBench`, in the JVM, transacted, 441 000
  messages a second for 518 000. Run again alone, one version after the other, twice
  (`ListenerBench -p provider=tassis-vm -p mode=transacted`): 477 000 ± 120 000 and
  511 000 ± 63 000 before, 482 000 ± 17 000 and 520 000 ± 69 000 after. That benchmark is
  noisy on this machine, and the two versions do the same.

## BENCH-20261012-03 — The first campaign: every benchmark, every provider

- **Date**: 2026-10-12
- **Commit**: the commit of the fix of BUG T-002 (branch `feat/m12-benchmarks`)
- **JVM**: Temurin 25+36-LTS, default flags
- **Hardware**: AMD Ryzen 7 5800X (8 cores, 16 threads), 16 GB given to WSL2
- **OS**: Ubuntu 20.04.6 LTS under WSL2, Linux 5.15.167.4
- **Versions compared with**: Apache ActiveMQ Artemis 2.57.0, Apache Qpid JMS 2.11.0
- **Exact command** (1 h 12 min):
  ```bash
  ./mvnw -ntp -Pbench -pl tassis-bench -am verify        # Maven 3.9.16
  java -jar tassis-bench/target/benchmarks.jar -prof gc -rf json
  ```
  Forks (2), warm-up (3 × 2 s) and measurement (5 × 3 s) are those each benchmark declares;
  `DrainBench` and `PoolBench` are single shots (5 to warm up, 10 measured, per fork).
- **Results**: the lines of JMH, one table per benchmark; `Alloc` is `gc.alloc.rate.norm`,
  what the whole JVM allocates per operation, client and broker together. The throughput of
  several threads is their sum.
  ```
  Benchmark                     (provider)  (size)   Mode  Cnt        Score        Error  Units   Alloc
  RoundTripBench.roundTrip       tassis-vm     100  thrpt   10  3293994.249  ± 81427.009  ops/s    2096  B/op
  RoundTripBench.roundTrip       tassis-vm   10000  thrpt   10   169754.129   ± 3367.133  ops/s   61472  B/op
  RoundTripBench.roundTrip      artemis-vm     100  thrpt   10    10725.004    ± 188.860  ops/s    6275  B/op
  RoundTripBench.roundTrip      artemis-vm   10000  thrpt   10     9346.359    ± 118.838  ops/s   42826  B/op
  RoundTripBench.roundTrip     tassis-amqp     100  thrpt   10     2771.444    ± 140.459  ops/s   38083  B/op
  RoundTripBench.roundTrip     tassis-amqp   10000  thrpt   10     2389.230     ± 67.107  ops/s  552822  B/op
  RoundTripBench.roundTrip     qpid-tassis     100  thrpt   10     4748.068    ± 128.586  ops/s   22814  B/op
  RoundTripBench.roundTrip     qpid-tassis   10000  thrpt   10     4312.974    ± 112.582  ops/s  322892  B/op
  RoundTripBench.roundTrip  tassis-artemis     100  thrpt   10     2505.017     ± 89.018  ops/s   23565  B/op
  RoundTripBench.roundTrip  tassis-artemis   10000  thrpt   10     2340.283     ± 77.024  ops/s  305427  B/op
  RoundTripBench.roundTrip    qpid-artemis     100  thrpt   10     6027.156    ± 235.653  ops/s    9263  B/op
  RoundTripBench.roundTrip    qpid-artemis   10000  thrpt   10     5591.678    ± 182.205  ops/s   72211  B/op

  Benchmark                  (provider)  (queues)   Mode  Cnt        Score         Error  Units  Alloc
  ContentionBench.threads01   tassis-vm       own  thrpt   10  3372454.683  ± 103147.492  ops/s   2080  B/op
  ContentionBench.threads01   tassis-vm    shared  thrpt   10  3396111.713   ± 56116.147  ops/s   2080  B/op
  ContentionBench.threads01  artemis-vm       own  thrpt   10     6772.028     ± 112.948  ops/s   7254  B/op
  ContentionBench.threads01  artemis-vm    shared  thrpt   10     6485.493     ± 234.254  ops/s   7243  B/op
  ContentionBench.threads02   tassis-vm       own  thrpt   10  1905731.850   ± 55090.781  ops/s   2095  B/op
  ContentionBench.threads02   tassis-vm    shared  thrpt   10  1952378.088   ± 63422.852  ops/s   2085  B/op
  ContentionBench.threads02  artemis-vm       own  thrpt   10    14820.121     ± 209.422  ops/s   7177  B/op
  ContentionBench.threads02  artemis-vm    shared  thrpt   10    14656.170     ± 278.525  ops/s   7098  B/op
  ContentionBench.threads04   tassis-vm       own  thrpt   10  1540217.401   ± 87194.792  ops/s   2081  B/op
  ContentionBench.threads04   tassis-vm    shared  thrpt   10  1498565.160   ± 40631.870  ops/s   2081  B/op
  ContentionBench.threads04  artemis-vm       own  thrpt   10    26753.130     ± 438.357  ops/s   7160  B/op
  ContentionBench.threads04  artemis-vm    shared  thrpt   10    27166.834     ± 283.068  ops/s   7019  B/op
  ContentionBench.threads08   tassis-vm       own  thrpt   10  1528499.308  ± 101369.128  ops/s   2081  B/op
  ContentionBench.threads08   tassis-vm    shared  thrpt   10  1295693.603   ± 76442.624  ops/s   2090  B/op
  ContentionBench.threads08  artemis-vm       own  thrpt   10    53506.416     ± 777.187  ops/s   7076  B/op
  ContentionBench.threads08  artemis-vm    shared  thrpt   10    52972.853     ± 748.060  ops/s   6874  B/op
  ContentionBench.threads16   tassis-vm       own  thrpt   10  1462773.996   ± 40522.520  ops/s   2089  B/op
  ContentionBench.threads16   tassis-vm    shared  thrpt   10  1241525.333   ± 90448.944  ops/s   2081  B/op
  ContentionBench.threads16  artemis-vm       own  thrpt   10    94071.747    ± 5366.451  ops/s   7019  B/op
  ContentionBench.threads16  artemis-vm    shared  thrpt   10    92416.669    ± 2694.522  ops/s   6846  B/op

  Benchmark                   (provider)  (waiters)   Mode  Cnt        Score         Error  Units  Alloc
  IdleWaitersBench.roundTrip   tassis-vm          0  thrpt   10  3282363.114  ± 100542.372  ops/s   2096  B/op
  IdleWaitersBench.roundTrip   tassis-vm        100  thrpt   10   217751.296   ± 17091.619  ops/s   2310  B/op
  IdleWaitersBench.roundTrip   tassis-vm       1000  thrpt   10    18216.090    ± 7726.251  ops/s   5850  B/op
  IdleWaitersBench.roundTrip  artemis-vm          0  thrpt   10    10768.038     ± 157.577  ops/s   6242  B/op
  IdleWaitersBench.roundTrip  artemis-vm        100  thrpt   10    10656.348     ± 158.899  ops/s   6422  B/op
  IdleWaitersBench.roundTrip  artemis-vm       1000  thrpt   10    10419.176     ± 855.881  ops/s   6468  B/op

  Benchmark               (delayed)  (provider)   Mode  Cnt        Score        Error  Units  Alloc
  BacklogBench.roundTrip          0   tassis-vm  thrpt   10  3264171.725  ± 57545.669  ops/s   2096  B/op
  BacklogBench.roundTrip          0  artemis-vm  thrpt   10    10661.016    ± 337.062  ops/s   6266  B/op
  BacklogBench.roundTrip       1000   tassis-vm  thrpt   10   196387.782   ± 4219.343  ops/s   2160  B/op
  BacklogBench.roundTrip       1000  artemis-vm  thrpt   10    10707.812    ± 189.101  ops/s   6394  B/op
  BacklogBench.roundTrip      10000   tassis-vm  thrpt   10    10340.360   ± 2924.135  ops/s   2243  B/op
  BacklogBench.roundTrip      10000  artemis-vm  thrpt   10     9414.157    ± 169.017  ops/s   6274  B/op

  Benchmark                  (mode)   (provider)   Mode  Cnt       Score        Error  Units  Alloc
  ListenerBench.deliver        auto    tassis-vm  thrpt   10  499640.151  ± 36452.391  ops/s   2147  B/op
  ListenerBench.deliver        auto   artemis-vm  thrpt   10  132171.904   ± 4066.499  ops/s   6072  B/op
  ListenerBench.deliver        auto  tassis-amqp  thrpt   10    6106.697    ± 121.744  ops/s  37767  B/op
  ListenerBench.deliver        auto  qpid-tassis  thrpt   10   37886.938   ± 1686.617  ops/s  22721  B/op
  ListenerBench.deliver     dups-ok    tassis-vm  thrpt   10  491127.480  ± 26976.446  ops/s   2146  B/op
  ListenerBench.deliver     dups-ok   artemis-vm  thrpt   10  137313.930   ± 5234.708  ops/s   5354  B/op
  ListenerBench.deliver     dups-ok  tassis-amqp  thrpt   10    5990.262    ± 105.822  ops/s  37738  B/op
  ListenerBench.deliver     dups-ok  qpid-tassis  thrpt   10   37478.311    ± 686.817  ops/s  22734  B/op
  ListenerBench.deliver  transacted    tassis-vm  thrpt   10  518201.117  ± 14456.077  ops/s   2335  B/op
  ListenerBench.deliver  transacted   artemis-vm  thrpt   10   11118.730    ± 105.186  ops/s   6850  B/op
  ListenerBench.deliver  transacted  tassis-amqp  thrpt   10    5943.895    ± 195.296  ops/s  37726  B/op
  ListenerBench.deliver  transacted  qpid-tassis  thrpt   10    4545.801     ± 97.640  ops/s  30956  B/op

  Benchmark         (broker)   (client)  Mode  Cnt    Score    Error  Units  Alloc
  DrainBench.drain    tassis     tassis    ss   20  182.365  ± 2.526  us/op  40276  B/op
  DrainBench.drain    tassis     qpid-1    ss   20  190.547  ± 2.134  us/op  24754  B/op
  DrainBench.drain    tassis  qpid-1000    ss   20    6.767  ± 0.461  us/op  23385  B/op
  DrainBench.drain   artemis     tassis    ss   20  190.951  ± 2.025  us/op  26479  B/op
  DrainBench.drain   artemis     qpid-1    ss   20  140.328  ± 2.889  us/op  10109  B/op
  DrainBench.drain   artemis  qpid-1000    ss   20    5.514  ± 0.236  us/op   9679  B/op

  Benchmark                          (provider)   Mode  Cnt        Score        Error  Units  Alloc
  SessionBench.sessionPerRoundTrip    tassis-vm  thrpt   10  1931920.201  ± 86285.497  ops/s   2672  B/op
  SessionBench.sessionPerRoundTrip   artemis-vm  thrpt   10     1434.724     ± 49.840  ops/s  56785  B/op
  SessionBench.sessionPerRoundTrip  tassis-amqp  thrpt   10     1297.366     ± 67.912  ops/s  51780  B/op
  SessionBench.sessionPerRoundTrip  qpid-tassis  thrpt   10      688.177     ± 58.876  ops/s  71977  B/op

  Benchmark               (broker)  (source)  Mode  Cnt     Score     Error  Units  Alloc
  PoolBench.openAndClose        vm    direct    ss   20     0.949   ± 0.368  us/op    916  B/op
  PoolBench.openAndClose        vm    pooled    ss   20     5.367   ± 1.742  us/op    708  B/op
  PoolBench.openAndClose   network    direct    ss   20  1037.750  ± 26.507  us/op  83559  B/op
  PoolBench.openAndClose   network    pooled    ss   20     7.604   ± 2.007  us/op    846  B/op
  ```
- **Comparison with the previous run**: the cases of BENCH-20261012-02 are within its errors
  (`RoundTripBench` 2 771 and 4 748 ops/s for 2 746 and 4 587; `PoolBench` 1 038 µs for
  1 071; `ListenerBench` 6 107 and 37 887 ops/s for 5 729 and 37 741). The rest is measured
  for the first time.

**What the figures say**, each to the question its benchmark was written for.

- **The single broker lock does not scale, and does not need to yet** (`ContentionBench`).
  One thread does 3.4 million round trips a second; two do 1.9 million between them, sixteen
  1.5 million. Queues of their own or a shared one make no difference before eight threads:
  the limit is the lock, not the queue. Artemis scales with its threads, from 6 800 to 94 000,
  and is still fifteen times under at sixteen. A broker of the JVM serves 1.5 million round
  trips a second whatever the number of its clients, which is five hundred times what one
  client of the network asks of it.
- **A receive that waits costs everybody** (`IdleWaitersBench`). 3.3 million round trips a
  second with nobody waiting, 218 000 with a hundred consumers waiting on other queues,
  18 000 with a thousand: every change wakes them all, and each looks at its queue again.
  Artemis does not move. This is the cost of the single condition, and the first thing to fix.
- **Delayed messages are scanned by every receive** (`BacklogBench`). 3.3 million round trips
  a second on an empty queue, 196 000 behind a thousand delayed messages, 10 000 behind ten
  thousand, where Artemis, which keeps them aside, stays at 10 000 throughout.
- **How a listener's session acknowledges does not show** (`ListenerBench`). 500 000,
  491 000 and 518 000 messages a second for automatic, lazy and transacted: within the
  errors. The lock acquisition M11.1 added is not measurable.
- **One credit at a time is what the Tassis client costs on the network** (`DrainBench`).
  182 µs a message, the same as Qpid JMS told to fetch one message at a time (191 µs), and
  twenty-seven times more than Qpid JMS as it comes, fetching a thousand ahead (6.8 µs). The
  figures against Artemis say the same (191, 140, 5.5). The round trip shows it too: 2 771 a
  second for the Tassis client where Qpid JMS does 4 748 against the same server, and
  delivery to a listener, 6 107 for 37 887.
- **The Tassis server is within reach of Artemis.** Qpid JMS does 4 748 round trips a second
  against it and 6 027 against Artemis; it empties a queue at 6.8 µs a message for 5.5.
- **The AMQP code allocates a lot.** A round trip of 100 bytes allocates 38 kB with the
  Tassis client and the Tassis server, 9 kB with Qpid JMS and Artemis; one of 10 kB, 553 kB
  for 72 kB. Both sides take part: 23 kB with only one of the two.
- **A session costs nothing in the JVM and 0.4 ms on the network** (`SessionBench`, beside
  `RoundTripBench` at 100 bytes). In the JVM a session, a producer and a consumer opened for
  each message take the round trip from 0.30 µs to 0.52 µs. Through the network they take it
  from 361 µs to 771 µs; Qpid JMS goes from 211 µs to 1 453 µs.
- **The pool is worth it on the network and only there** (`PoolBench`). A connection of the
  network is opened and closed in 1 038 µs and borrowed and returned in 7.6 µs; one of the
  JVM in 0.9 µs, less than the 5.4 µs of the pool. That is the choice M11b-2 made for
  injected contexts.
- **In the JVM, Tassis is three hundred times faster than Artemis in the JVM** on a round trip
  (3.3 million a second for 10 700), and eighteen times on 10 kB. Not a fair fight and not meant
  as one: Artemis reaches its broker of the JVM through its protocol and its thread pools,
  Tassis through a method call. It is the figure of what an in-VM broker is for.

## BENCH-20261012-02 — The server sends its frames without waiting (BUG T-002)

- **Date**: 2026-10-12
- **Commit**: the commit of the fix (branch `feat/m12-benchmarks`)
- **JVM**: Temurin 25+36-LTS, default flags
- **Hardware**: AMD Ryzen 7 5800X (8 cores, 16 threads), 16 GB given to WSL2
- **OS**: Ubuntu 20.04.6 LTS under WSL2, Linux 5.15.167.4
- **Exact command**: the same as BENCH-20261012-01
- **Results**:
  ```
  Benchmark                  (provider)  (size)   Mode  Cnt     Score     Error  Units
  RoundTripBench.roundTrip  tassis-amqp     100  thrpt   10  2746.241 ± 107.912  ops/s
  RoundTripBench.roundTrip  qpid-tassis     100  thrpt   10  4586.959 ± 161.706  ops/s
  Benchmark               (broker)  (source)  Mode  Cnt     Score    Error  Units
  PoolBench.openAndClose   network    direct    ss   20  1071.138 ± 37.377  us/op
  Benchmark              (mode)   (provider)   Mode  Cnt      Score      Error  Units
  ListenerBench.deliver    auto  tassis-amqp  thrpt   10   5729.100 ±  347.949  ops/s
  ListenerBench.deliver    auto  qpid-tassis  thrpt   10  37740.835 ± 1946.785  ops/s
  ```
- **Comparison with the previous run** (BENCH-20261012-01):

  | Benchmark | before | after | |
  |---|---|---|---|
  | `RoundTripBench`, Qpid JMS → Tassis server | 20.6 ops/s | 4 587 ops/s | **222× faster** |
  | `PoolBench`, a connection opened by the Tassis client | 50.8 ms | 1.07 ms | **47× faster** |
  | `ListenerBench`, Qpid JMS → Tassis server | 7 520 ops/s | 37 741 ops/s | **5.0× faster** |
  | `ListenerBench`, Tassis client → Tassis server | 2 451 ops/s | 5 729 ops/s | **2.3× faster** |
  | `RoundTripBench`, Tassis client → Tassis server | 2 545 ops/s | 2 746 ops/s | within the error |

  The round trip of the Tassis client did not move: its own socket already sent without
  waiting, and it acknowledges at once what the server sends, having something to say back.

## BENCH-20261012-01 — The network before the fix of BUG T-002

The first run of the benchmarks showed a third-party client some 48 ms an exchange against a
`TassisServer`. Kept as the reference the fix is measured against.

- **Date**: 2026-10-12
- **Commit**: 83a0d17, with the benchmarks of the commit that follows it
- **JVM**: Temurin 25+36-LTS, default flags
- **Hardware**: AMD Ryzen 7 5800X (8 cores, 16 threads), 16 GB given to WSL2
- **OS**: Ubuntu 20.04.6 LTS under WSL2, Linux 5.15.167.4
- **Exact command**:
  ```bash
  ./mvnw -ntp -Pbench -pl tassis-bench -am verify        # Maven 3.9.16
  java -jar tassis-bench/target/benchmarks.jar RoundTripBench -p provider=tassis-amqp,qpid-tassis -p size=100
  java -jar tassis-bench/target/benchmarks.jar PoolBench -p broker=network -p source=direct
  java -jar tassis-bench/target/benchmarks.jar ListenerBench -p provider=tassis-amqp,qpid-tassis -p mode=auto
  ```
  Forks, warm-up and measurement are those each benchmark declares.
- **Results**:
  ```
  Benchmark                  (provider)  (size)   Mode  Cnt     Score     Error  Units
  RoundTripBench.roundTrip  tassis-amqp     100  thrpt   10  2545.179 ± 195.140  ops/s
  RoundTripBench.roundTrip  qpid-tassis     100  thrpt   10    20.640 ±   1.362  ops/s
  Benchmark               (broker)  (source)  Mode  Cnt      Score     Error  Units
  PoolBench.openAndClose   network    direct    ss   20  50765.148 ± 404.642  us/op
  Benchmark              (mode)   (provider)   Mode  Cnt     Score      Error  Units
  ListenerBench.deliver    auto  tassis-amqp  thrpt   10  2451.336 ±  344.398  ops/s
  ListenerBench.deliver    auto  qpid-tassis  thrpt   10  7519.694 ± 2908.742  ops/s
  ```
- **Comparison with the previous run**: none, this is the first.
