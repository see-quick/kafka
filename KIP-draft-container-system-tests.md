# KIP-XXXX: Container-based system tests with JUnit and Testcontainers

## Status
  
- **Current state:** Under Discussion
- **Discussion thread:** TBD
- **JIRA:** TBD
- **Released:** TBD

Please keep the discussion on the mailing list rather than commenting on the wiki (wiki
discussions get unwieldy fast).

## Motivation

System tests are the only tests that run Kafka as real processes, yet contributors run them
least: writing one means learning Python and ducktape, and running one locally means setting up
ducker nodes. So few people write them, and their failures surface late, in nightly runs.

This KIP makes system tests as easy to write and run as integration tests: same language, same
JUnit framework, `@ClusterTest`-style annotations, with containers as the execution mode. That
also means less to maintain, and some tests get faster (the compression test takes ~15 s instead of
~25 s, not counting ducktape's 60 s consumer idle timeout).

Most importantly, the tests run Kafka from the official Docker image that users deploy. Today
only a few sanity checks in `docker/test` cover it, since ducktape does not use the image. With
this suite, every system test also tests the image.

The image can also be built on other base images, which matters for environments that require
FIPS-enabled cryptographic providers: the same tests then run on a FIPS host, with a JDK and
base image configured for FIPS, which shows that Kafka works with those providers.

It also lets tests use Kafka the way users do. Command line tools can drive real operations, so
gaps between them and the Admin API are caught: while implementing
[KIP-1066](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/311627566/KIP-1066+Mechanism+to+cordon+brokers+and+log+directories),
a scenario worked through the Admin API but not through `kafka-configs.sh`, and only manual
testing found it.

The goal is one system test framework: the suite replaces ducktape in phases, and ducktape is
retired once Kafka no longer supports the releases that only ducktape can run.

## Public Interfaces

None. There is no change to the binary log format, the network protocol, public client classes,
configuration, monitoring or command line tools, and the new module is not part of a release.

The changes below are for Kafka developers only. Like the existing `@ClusterTest` framework, they
are not public API:

- A `systemtests` module with Gradle tasks and properties to run the suite and build an image.
- Test annotations in `test-common` that describe the cluster a test needs.
- `docker/jvm` builds on any base image that meets a documented list of requirements, not only an
  Alpine one.

## Proposed Changes

A new `systemtests` module with JUnit 5 tests that run Kafka in containers ([Testcontainers](https://github.com/testcontainers/testcontainers-java)),
started from Kafka's official Docker image. It needs only Docker or Podman, so it can run on a
laptop, and it has its own Gradle task, separate from `./gradlew test`.

### Phases

1. **Initial implementation:** Kafka 4.0 and later, run from the official Docker images. Tests
   are ported from ducktape one module at a time.
2. **Extended compatibility:** older releases that Kafka still supports, which have no official
   image or still need ZooKeeper, run from their release archives. A launcher image unpacks a
   release's archive and starts it with that release's own scripts, so compatibility and upgrade
   tests with older brokers and clients can be ported too. Whether this is worth it is decided
   after the first phase, by how many tests still need those releases.
3. **Completion:** once Kafka drops compatibility with releases older than 4.0 in a future major
   version, the remaining tests are removed or ported, and ducktape is retired.

Until then, both frameworks run side by side.

### `@ClusterSystemTest`

Tests declare their cluster with `@ClusterSystemTest`, which looks like `@ClusterTest` and uses
the same JUnit extension. It is a separate annotation because some of `@ClusterTest`'s
attributes cannot apply to a container cluster, such as `metadataVersion`, which the image
decides, and a few options, such as the images to run, apply only to containers.

```java
@ClusterSystemTest(types = {Type.KRAFT, Type.CO_KRAFT}, brokers = 3, controllers = 3,
    brokerSecurityProtocol = SecurityProtocol.SASL_SSL,
    serverProperties = @ClusterConfigProperty(key = "sasl.enabled.mechanisms", value = "SCRAM-SHA-512"),
    parameters = @ClusterParameter(name = "failureMode", values = {"clean_bounce", "hard_bounce"}))
void testReplication(ClusterInstance cluster, @Param("failureMode") FailureMode failureMode) { ... }
```

Each combination runs as its own invocation on a fresh cluster. The runtime provisions what the
configuration implies, such as TLS certificates, SASL users and a Kerberos KDC, so tests do not
set these up themselves. Other options can cover, for example, cross-version runs over several
images, dynamic KRaft quorums, several log directories per broker, tiered storage and network
faults.

### Container cluster API

A test gets the same `ClusterInstance` as with `@ClusterTest`, and its methods work the same way,
except those that need the nodes in the test JVM, such as `brokers()` and `authorizers()`. The
container implementation, `ContainerClusterInstance`, adds these operations:

| Area                            | Operations                                                                                                              |
|---------------------------------|-------------------------------------------------------------------------------------------------------------------------|
| Clean stop and start            | shutdownController, startController (brokers use the existing shutdownBroker, startBroker)                              |
| Hard kill                       | killBroker, killController                                                                                              |
| Restart on the same data volume | restartBroker(id), restartNode                                                                                          |
| Configuration change            | overrideServerProperties, for nodes restarted afterwards                                                                |
| Listener and security change    | openListener, setInternalListener, setInterBrokerListener, closeInternalListener, setClientSaslMechanisms               |
| Upgrade to another release      | replaceBroker(id, image)                                                                                                |
| Data loss                       | wipeNodeData                                                                                                            |
| Late joining node               | startWithoutNodes                                                                                                       |
| Log directory failure           | failLogDir, logDirs                                                                                                     |
| Network faults                  | networkFaults(): isolate, reconnect, addLatency, limitBandwidth, cutConnections, restoreConnections, clearToxics, reset |
| Clients in other containers     | network, networkBootstrapServers, networkClientConfig, networkClientFiles, networkClientEnv                             |
| Image and logs                  | image, nodeLogs                                                                                                         |

### Containers for clients, Connect and Streams

The test's own Admin client, producer and consumer connect from the test JVM. Everything else
that talks to the cluster runs in its own container on the cluster's network, the way users run
it: the shipped verifiable and console clients, standalone and distributed Connect workers, and
Streams applications from the Streams test jar. A client or Streams container can use a
different image than the brokers, which is what cross-version tests need.

### Faults, restarts and upgrades

Each node is a real process in its own container, with its own data volume, so tests can exercise
what a real deployment goes through, using the operations in "Container cluster API":

- Clean stops and hard kills (SIGTERM and SIGKILL).
- Network partitions, latency, bandwidth limits and cut connections.
- Log directory failures.
- Nodes that lose their data, or join after the cluster has started.
- Rolling restarts with changed configuration, listeners or security protocols.
- Rolling upgrades to another release over the same data.
- Clean stops and kills of client, Connect worker and Streams application containers.

### Command line tools

The plan is to cover the shipped CLIs by running them in a container against the cluster, so
operations are tested end to end as users perform them, not only through the Admin API, e.g.
`kafka-topics.sh`, `kafka-configs.sh`, `kafka-acls.sh`, `kafka-consumer-groups.sh`,
`kafka-share-groups.sh`, `kafka-features.sh`, `kafka-metadata-quorum.sh`,
`kafka-reassign-partitions.sh`, `kafka-get-offsets.sh` and `kafka-delegation-tokens.sh`.

### Running the suite

Anyone can run the suite with released artifacts only. By default, it runs a released image such
as `apache/kafka:latest`. A Gradle task builds an image from the checkout, and project properties
choose what is tested, for example:

- The image under test, and images of older releases for upgrade and cross-version tests.
- The clients the test JVM uses, from an unpacked release's `libs/` directory (by default, the
  checkout's).
- The Streams and Connect test jars of the release under test, from Maven Central (by default,
  the checkout's).
- Which groups of tests run, such as `sanity` or `security`, and how many run in parallel.

### Comparison with ducktape

| Feature                                                   | ducktape                                                                                 | This suite                                                                                        |
|-----------------------------------------------------------|------------------------------------------------------------------------------------------|---------------------------------------------------------------------------------------------------|
| Language and runner                                       | Python, ducktape                                                                         | Java, JUnit 5                                                                                     |
| Framework popularity                                      | used mainly by Kafka (~25 GitHub stars)                                                  | JUnit and Testcontainers, widely used in Java projects (~7k and ~9k GitHub stars)                 |
| Runs locally with                                         | ducker nodes (Docker or Podman)                                                          | Docker or Podman                                                                                  |
| Kafka under test                                          | the checkout, copied into generic nodes                                                  | the official Docker image, released or built from the checkout                                    |
| Tests the Docker image users run                          | No                                                                                       | Yes                                                                                               |
| Debugging                                                 | logs, a Python debugger on the test, and a remote JVM debugger on processes in the nodes | logs, a debugger on the test JVM, and a remote JVM debugger on the nodes                          |
| Same model as `@ClusterTest`                              | No                                                                                       | Yes, a matching annotation, same JUnit extension                                                  |
| Run a single test from an IDE                             | No                                                                                       | Yes                                                                                               |
| Image or node build before a run                          | ducker node image                                                                        | None with a released image                                                                        |
| Container lifecycle                                       | reuses a pre-started pool of containers across tests, for efficiency                     | creates a fresh set of containers for each test invocation, for isolation                         |
| TLS, SASL and Kerberos KDC set up                         | by each test or service                                                                  | by the runtime, from the declared protocol                                                        |
| Breaking API changes caught                               | when the test runs                                                                       | at compile time                                                                                   |
| Releases older than 4.0                                   | Yes                                                                                      | Kafka 4.0 and later; older releases possibly in the second phase                                  |
| Clean stops, hard kills, rolling restarts and upgrades    | Yes                                                                                      | Yes                                                                                               |
| Pausing a process                                         | Yes (SIGSTOP)                                                                            | Not yet (pausing the container)                                                                   |
| Network partitions                                        | Yes (Trogdor)                                                                            | Yes                                                                                               |
| Network latency and bandwidth limits                      | Yes (Trogdor)                                                                            | Yes (Toxiproxy)                                                                                   |
| Cutting connections to a node, without a full partition   | No                                                                                       | Yes (Toxiproxy)                                                                                   |
| Log directory failures                                    | Yes                                                                                      | Yes                                                                                               |
| Unreadable files on a node                                | Yes (Trogdor)                                                                            | No                                                                                                |
| SSL, SASL (PLAIN, SCRAM, GSSAPI), ACLs, delegation tokens | Yes                                                                                      | Yes                                                                                               |
| Connect and Streams                                       | Yes                                                                                      | Yes                                                                                               |
| Command line tools                                        | Yes                                                                                      | Yes                                                                                               |
| Other base images and FIPS hosts                          | No                                                                                       | Yes                                                                                               |
| JMX metrics from the nodes                                | Yes                                                                                      | Not yet (`kafka-jmx.sh` against the node's JMX port)                                              |
| Benchmarks and Trogdor workloads                          | Yes                                                                                      | No; a possible follow-up KIP if there is demand, since benchmarks need nodes on separate machines |

### Diagnostics

A failed test keeps the full output of every container it used, under
`systemtests/build/test-logs/`. By default these directories are only written for failed tests;
an option keeps them for passing tests too, e.g. to compare a flaky test's passing and failing
runs. Each file is one container's full output, for example:

```
2026-10-27_14-06-33_656                            # run (session timestamp)
└── ConnectShutdownST                              # test class
    └── testParallelCleanRestartsUnderLoad         # test method
        └── testParallelCleanRestartsUnderLoad__1__Type_Container-Isolated__..._b034ff6e   # invocation
            └── attempt-1                          # retry attempt
                ├── connect-worker-1.log           # companions: connect-*, client-*, streams-*
                ├── connect-worker-2.log
                ├── connect-worker-3.log
                ├── connect-worker-4.log
                ├── kafka-broker-1.log             # nodes: kafka-<broker|controller|combined>-<id>.log
                └── kafka-controller-0.log
```

## Compatibility, Deprecation, and Migration Plan

- There is no impact on users or upgrades; this concerns the project's tests only. The module is
  not part of a release, and its dependencies, such as Testcontainers, are test-only.
- The new suite runs alongside ducktape until ducktape is retired. A ducktape test is removed
  only after it and its port have agreed for a release cycle, and each removal is proposed
  separately.
- Test code comes from the branch under test; older releases come from their official images,
  and in the second phase also from their release archives. Features a release may lack are gated on the running cluster, not the checkout, so a test skips
  instead of failing.
- Tests covering compatibility with **releases older than 4.0**, such as 2.x and 3.x clients,
  **stay in ducktape** until the second phase ports them or Kafka drops compatibility with those
  releases.
- Release candidates are tested with both frameworks during the migration: ducktape for the tests
  not yet migrated, and this suite for the migrated ones, run against the release candidate's
  Docker image. Once the migration is complete, this suite alone covers release candidates.

## Test Plan

The suite largely tests itself. Each ported test keeps the scenario and assertions of its ducktape
test, both run side by side on the same builds, and a port replaces its ducktape test only after
they have agreed for a release cycle. The test runtime has its own unit tests, and the suite runs
on Docker and Podman, on the default and other base images, and its FIPS tests on a FIPS host.

To show nothing else breaks: the existing `@ClusterTest` tests keep passing on the shared JUnit
extension, the system tests live in their own module and never run in the regular unit and
integration tasks, and `docker/test` keeps passing on the default image.

## Documentation Plan

There is no change to the user documentation. Developer documentation:

- `systemtests/README.md`: how to run and write a test.
- `docker/README.md`: how to build the image on a different base image.
- `tests/README.md`: a pointer to the new suite.

## Rejected Alternatives

- **Keep extending ducktape:** keeps two languages and test runners, and still does not test
  the Docker image users run.
- **In-JVM `@ClusterTest` only:** every node runs in the test JVM on the checkout's classpath, so
  there are no other releases to upgrade from, no real process to kill, and no shipped tools,
  image or environment (such as FIPS) under test.
- **A container execution mode on `@ClusterTest` itself:** its `metadataVersion` cannot be
  honoured by an image, and the container-only attributes would be ignored by every in-JVM test.
- **Replace ducktape in one step:** older releases need the launcher image first, and every
  ported test should prove itself next to its ducktape test before the original goes, so the
  migration is done in phases instead.
