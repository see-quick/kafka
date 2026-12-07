# Kafka E2E system tests on Testcontainers

JUnit 5 system tests that run real Kafka clusters in containers, from the same Docker image
Kafka ships (`docker/jvm`). They are meant to replace the ducktape suite under `tests/`, one
component at a time. Each ported class names the ducktape test it replaces in its Javadoc.

## Running

The tests need a JDK and Docker or Podman. With Podman, point Testcontainers at its
Docker-compatible API socket (`DOCKER_HOST`) and set `CONTAINER_RUNTIME=podman` for the image build.

```bash
# Every system test against the default image (apache/kafka:latest)
./gradlew :systemtests:systemTest

# One class, or one method
./gradlew :systemtests:systemTest --tests 'org.apache.kafka.systemtests.core.ReplicationST'
./gradlew :systemtests:systemTest --tests 'org.apache.kafka.systemtests.core.ReplicationST.testHardBounce'

# Against an image built from this checkout
./gradlew :systemtests:buildSystemTestImage -PsystemTestImage=kafka-systemtest:local
./gradlew :systemtests:systemTest -PkafkaSystemTestsImage=localhost/kafka-systemtest:local
```

Needs Docker or Podman. Tests run one at a time (`maxParallelForks = 1`); a cluster with a few
brokers takes 10-20s to start.

### Gradle properties

| Property                                        | Task                   | Purpose                                                                                                                                                                                                                                                                                        |
|-------------------------------------------------|------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `-PkafkaSystemTestsImage=<image>`               | `systemTest`           | Image for every cluster. Tests with `respectImageOverride = false` (cross-version, upgrade) keep their own.                                                                                                                                                                                    |
| `-PkafkaSystemTestsImages=<ver>=<image>,...`    | `systemTest`           | Images for older releases used by cross-version and upgrade tests, instead of `apache/kafka:<ver>`.                                                                                                                                                                                            |
| `-PkafkaSystemTestsProfiles=<p,...>`            | `systemTest`           | Runs only these packages, e.g. `connect,client` (cli, client, connect, core, sanity, security, streams, upgrade). An unknown name fails with the list. Combines with `--tests`.                                                                                                                |
| `-PkafkaSystemTestsStreamsTestJar=<jar,...>`    | `systemTest`           | Jars with the Streams test apps the Streams tests run, comma-separated. Defaults to this checkout's `:streams` test and test-fixtures jars. A shim for the one `org.apache.kafka.test.TestUtils` method the apps use (`src/streamsAppShim`) is always added, so no clients test jar is needed. |
| `-PkafkaSystemTestsConnectTestPluginsJar=<jar>` | `systemTest`           | Connect test connectors (Mock*, Verifiable*). Defaults to this checkout's `:connect:test-plugins`, which needs the same Kafka line; against an older image pass that release's `org.apache.kafka:connect-test-plugins` jar.                                                                    |
| `-PkafkaSystemTestsClientLibs=<dir>`            | `systemTest`           | A distribution's `libs/` directory: the test JVM's Java clients (`kafka-clients` and its runtime dependencies) run from there instead of this checkout. The swaps are logged.                                                                                                                  |
| `-PkafkaSystemTestsForks=<n>`                   | `systemTest`           | Test JVMs running in parallel, each with its own clusters (default 1). Size it to the container runtime: a cluster is 4 to 7 containers.                                                                                                                                                       |
| `-PkafkaSystemTestsMemoryProbe=true`            | `systemTest`           | Samples every cluster's containers and the test JVM heap; logs each invocation's peaks and writes them to `build/reports/systemtest-memory/`. For sizing `kafkaSystemTestsForks`; off by default.                                                                                              |
| `-PkafkaSystemTestsDebugNodes=all`              | `systemTest`           | Lets a remote JVM debugger attach to the nodes: `all` or node ids such as `0,1`. Node N listens on host port 5005 + N; run one test at a time with it.                                                                                                                                         |
| `-PkafkaSystemTestsKeepLogs=true`               | `systemTest`           | Writes the container logs of passing tests too, not only of failed ones, under `build/test-logs/`. Useful to compare a flaky test's passing and failing runs; off by default.                                                                                                                  |
| `-PkafkaSystemtestsFips=true`                   | `systemTest`           | Also runs `@Tag("fips")` tests. Needs a FIPS host and a FIPS-capable image.                                                                                                                                                                                                                    |
| `-PsystemTestImage=<name:tag>`                  | `buildSystemTestImage` | Name of the built image.                                                                                                                                                                                                                                                                       |
| `-PsystemTestBaseImage=<image>`                 | `buildSystemTestImage` | Base image (distribution and JDK), e.g. another OpenJDK runtime image. Must meet `docker/README.md` "Using a different base image".                                                                                                                                                            |
| `-PsystemTestPlatform=linux/arm64`              | `buildSystemTestImage` | Pins the architecture, so a multi-arch base is not run emulated.                                                                                                                                                                                                                               |

## Writing a test

A test class holds tests only. Helpers live in `utils/`, so a test reads as a short list of steps.

```java
@ClusterSystemTest(types = {Type.KRAFT, Type.CO_KRAFT}, brokers = 3, controllers = 3,
    parameters = @ClusterParameter(name = "failureMode", values = {"clean_bounce", "hard_bounce"}))
@Timeout(600)
void testReplication(ClusterInstance cluster, @Param("failureMode") FailureMode failureMode) throws Exception {
    cluster.createTopic(TOPIC, PARTITIONS, REPLICATION_FACTOR, TOPIC_CONFIG);
    EndToEndUtils.produceConsumeValidate(cluster, TOPIC, Map.of(), false,
        c -> BrokerFailureUtils.failLeader(c, TOPIC, failureMode));
}
```

`@ClusterSystemTest` (or `@ClusterSystemTests` for several configurations) declares the cluster,
and the runtime provisions everything it implies: TLS certificates, SASL users, a Kerberos KDC.
Each configuration becomes its own test invocation on a fresh cluster.

| Attribute                                  | Meaning                                                                                                                          |
|--------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------|
| `types`                                    | `KRAFT` (separate controllers) and/or `CO_KRAFT` (combined broker+controller nodes)                                              |
| `brokers`, `controllers`                   | Node counts                                                                                                                      |
| `brokerSecurityProtocol`                   | `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, `SASL_SSL`; certificates and users are generated                                           |
| `serverProperties`                         | Broker/controller properties, e.g. `sasl.enabled.mechanisms`, `inter.broker.listener.name`                                       |
| `disksPerBroker`                           | Log directories per broker (`/var/lib/kafka/data/disk-N`)                                                                        |
| `networkFaults`                            | Routes the nodes' listeners through Toxiproxy, see [Fault injection](#fault-injection)                                           |
| `containerImages` / `containerImageSource` | One invocation per image, e.g. for cross-version tests                                                                           |
| `respectImageOverride`                     | `false` keeps the test's own images when `-PkafkaSystemTestsImage` is set                                                        |
| `standalone`                               | Dynamic KRaft quorum (KIP-853): controller 0 the only initial voter, the others observers                                        |
| `initialControllers`                       | Dynamic KRaft quorum (KIP-853): every controller an initial voter (`--initial-controllers`)                                      |
| `tieredStorage`                            | Tiered storage with Kafka's `LocalTieredStorage` test plugin from this checkout; topics opt in with `remote.storage.enable=true` |
| `parameters`                               | Test parameters (ducktape's `@matrix`), see below                                                                                |

`parameters` crosses every cluster configuration with every combination of the
`@ClusterParameter` values, one invocation each, with the values in the display name. The test
reads them through `@Param("name")` method parameters, converted to `String`, `boolean`, `int`,
`long` or an enum (`"hard_bounce"` for `HARD_BOUNCE`). On `@ClusterSystemTests`, `parameters`
applies to every configuration in it. Values only known at discovery come from a static method of
the test class, `@ClusterParameter(name = "fromVersion", valuesSource = "olderReleases")`, as
`containerImageSource` does for images.

Security examples: `brokerSecurityProtocol = SASL_SSL` with `sasl.enabled.mechanisms=SCRAM-SHA-512`,
`PLAIN` or `GSSAPI`; GSSAPI between brokers with `inter.broker.listener.name=NETWORK` and
`sasl.mechanism.inter.broker.protocol=GSSAPI`. FIPS-only classes carry `@FipsEnabled`.

Features a broker may not have are gated on the running cluster, not on the checkout:
`BrokerFeatures.assumeMetadataVersionAtLeast(cluster, MetadataVersion.IBP_4_3_IV0)`.

### Listeners

| Listener     | Used by                                                                                                       |
|--------------|---------------------------------------------------------------------------------------------------------------|
| `EXTERNAL`   | The test JVM's own clients (`cluster.admin()`, `producer()`, `consumer()`), via a host port                   |
| `NETWORK`    | Containers next to the cluster (client tools, Connect, Streams) as `kafka-<id>:9095`; optionally inter-broker |
| `INTERNAL`   | Inter-broker traffic (PLAINTEXT) unless a test moves it to `NETWORK`                                          |
| `CONTROLLER` | KRaft quorum                                                                                                  |

The listeners are a plan the nodes are created from (`ContainerClusterInstance.listeners()`), and
a test can change it between rolling restarts, as ducktape's security rolling upgrade does:
`openListener(name, protocol, mechanisms...)` adds a container-side listener, `setClientSaslMechanisms`
changes what the client listeners accept, `setInternalListener` / `closeInternalListener` open, change or
close the inter-broker one (`setInternalListener(SSL, null, true)` makes it mutual TLS, brokers
authenticate as `ContainerSslManager.BROKER_PRINCIPAL`), `setInterBrokerListener` moves inter-broker traffic. A change applies to
brokers restarted afterwards with `restartBroker(id)`: a new container over the same data volume and
host ports. TLS material exists on every cluster for this; a KDC or SCRAM user is provisioned when a
mechanism needs one. Container clients reach another listener with `KafkaClientToolContainer.onListener`.

### Companion containers

Built from the cluster (`ClusterInstance`) inside the test, closed with try-with-resources. They
join the cluster network and use its security settings.

| Fixture                    | Runs                                                                                                       | ducktape counterpart                                          |
|----------------------------|------------------------------------------------------------------------------------------------------------|---------------------------------------------------------------|
| `KafkaClientToolContainer` | `kafka-verifiable-producer.sh`, `kafka-verifiable-consumer.sh`, `kafka-console-consumer.sh` from any image | `VerifiableProducer`, `VerifiableConsumer`, `ConsoleConsumer` |
| `KafkaConnectContainer`    | A standalone or distributed Connect worker on the cluster's image                                          | `ConnectStandaloneService`, `ConnectDistributedService`       |
| `KafkaStreamsContainer`    | A Streams test app (smoke, upgrade, broker compatibility) on any image                                     | Streams services                                              |
| `ContainerKerberosManager` | MIT KDC, started by the runtime for GSSAPI                                                                 | `MiniKdc`                                                     |

Where the connectors come from: the Connect runtime, REST API and FileStream connectors
(`withDistributionPlugins("connect-file")`) are the image's own. The Mock and Verifiable connectors
(`withTestPlugins()`) are a separate jar copied in, see `kafkaSystemTestsConnectTestPluginsJar`;
`ConnectWorkers` fails fast when that jar is from a newer Kafka line than the image, since its
connectors would not load. ducktape instead takes both plugin jars from `connect/*/build/libs` of
the source tree it mounts at `/opt/kafka-dev`, so they exist only where that tree was built.

Where the Streams apps come from: the Streams library is the image's own, the apps
(`org.apache.kafka.streams.tests.*`) are jars copied in, see `kafkaSystemTestsStreamsTestJar`. A
shim (`src/streamsAppShim`) always adds `org.apache.kafka.test.TestUtils.tempDirectory()`, the
only method of the clients test fixtures the apps use, so no clients test jar has to be fetched
per release; another method the apps start to call fails with `NoSuchMethodError` and goes into the
shim. Apps of older releases (`StreamsUpgradeST`, the 4.3 client of `StreamsSmokeST`) run on that
release's image from `-PkafkaSystemTestsImages`: the upgrade apps from this checkout's
`streams/upgrade-system-tests-<XY>` modules, as in ducktape. Those images need libstdc++ for
RocksDB: `docker/jvm` now installs it, but the Alpine `apache/kafka` images already published lack
it and cannot run a Streams app with state stores, so map images that have it.

### Utils

| Class                          | What it does                                                                                                                |
|--------------------------------|-----------------------------------------------------------------------------------------------------------------------------|
| `EndToEndUtils`                | ducktape's EndToEndTest flow: verifiable producer and consumer around an action, then delivery validation                   |
| `VerifiableClientUtils`        | Reads the verifiable clients' JSON events; `assertDelivered` = ducktape's `validate_delivery`                               |
| `VerifiableConsumerGroup`      | Restartable verifiable consumers in one group with ducktape's per-member state checks; member and broker bounces            |
| `VerifiableShareConsumerGroup` | Restartable verifiable share consumers in one share group; consumed/acknowledged counts, distinct records, ack patterns     |
| `ShareGroupDlqUtils`           | Share group dead-letter queues (KIP-1191): DLQ topics and group configs, reading a DLQ topic back, per-partition routing    |
| `TieredStorageUtils`           | Topics on tiered storage and the earliest offset still on local disk                                                        |
| `BrokerFailureUtils`           | `FailureMode` (clean/hard shutdown/bounce), rolling restarts incl. with a changed config, partition leader/follower/ISR, fencing, network faults |
| `ControllerUtils`              | Active controller, failover, voters caught up, leader/voters/observers checks, add and remove voters                        |
| `LogDirUtils`                  | Pin partitions to log dirs, fail a log dir                                                                                  |
| `WaitUtils`                    | Polling with a timeout. Tests never sleep for a fixed time                                                                  |
| `ClientUtils`                  | Produce/consume from the test JVM                                                                                           |
| `ConnectWorkers`               | A distributed Connect cluster of n workers: REST per worker, bounces, the verifiable connectors' records, status waits      |
| `ConnectRestClient`            | The Connect REST API, as ducktape's `ConnectDistributedService` calls it                                                    |
| `TestConnectors`               | Configs of the test and FileStream connectors as ducktape creates them; seqno validation                                    |
| `StreamsSmokeUtils`            | ducktape's Streams smoke test services: the smoke topics, driver and processors                                             |
| `StreamsUpgradeUtils`          | Three restartable `StreamsUpgradeTest` processors over their own state, rolling bounces between releases, `olderReleases()` |
| `AuthorizationUtils`           | Enable an authorizer with super users on a running cluster (rolling restart), cluster ACLs via `kafka-acls.sh` on the inter-broker listener |
| `DelegationTokenUtils`         | `kafka-delegation-tokens.sh` create/renew/expire from a GSSAPI client, and the SCRAM `tokenauth` client config for a token |
| `KRaftUtils`                   | Metadata snapshot and segment checks on a node, kill + wipe + restart of a node (ducktape `clean_node`), bulk topic creation |

## Fault injection

| Fault                                         | API                                                                                                   | Needs                                                   |
|-----------------------------------------------|-------------------------------------------------------------------------------------------------------|---------------------------------------------------------|
| Clean stop/start of a broker                  | `shutdownBroker(id)`, `startBroker(id)`                                                               | Nothing. The stop fails if the broker had to be killed. |
| Hard kill (SIGKILL)                           | `ContainerClusterInstance.killBroker(id)`, `killController(id)`                                       | Nothing                                                 |
| Controller stop/start                         | `shutdownController(id)`, `killController(id)`, `startController(id)`                                 | Nothing                                                 |
| Full network partition                        | `networkFaults().isolate(id)`, `reconnect(id)`                                                        | Nothing                                                 |
| Latency, bandwidth, cut connections to a node | `networkFaults().addLatency`, `limitBandwidth`, `cutConnections`, `restoreConnections`, `clearToxics` | `networkFaults = true`                                  |
| Log directory failure                         | `failLogDir(brokerId, dirIndex)`                                                                      | `disksPerBroker >= 2`                                   |
| Wiped data (ducktape `clean_node`)            | `wipeNodeData(id)` on a stopped or killed node, then `startBroker`/`startController`                  | Nothing. The node formats afresh and rebuilds from the quorum|
| Node left out of the start                    | `startWithoutNodes(ids)` with `autoStart = AutoStart.NO`, then `startController(id)`                  | Nothing. ducktape's `nodes_to_skip`, e.g. a controller joining later|

Toxiproxy faults act on connections *to* a node; the node's own outgoing connections are not
affected, so `cutConnections` is not a partition (use `isolate`). The test JVM's clients bypass
Toxiproxy. `networkFaults` is not supported together with GSSAPI yet.

## Logs and reports

- Broker output is logged as `kafka-container.<id>`, companions as `client-container.<name>`,
  `connect-container`, `streams-container`, `kdc-container` (see
  `src/test/resources/log4j2.yaml`). Everything logged ends up in the JUnit XML, one line per
  line a container printed, as `[<UTC time>] <container> | <line>` (e.g. `kafka-1 | WARN ...`),
  so `grep 'kafka-1 |'` or `grep '| .*ERROR'` finds a node's lines or its errors.
- The verifiable clients' stdout (one line per record) is logged at DEBUG and their stderr at
  ERROR, with `client-container` at INFO, so per-record output stays out of the report. Set it to
  DEBUG to see it.
- On a failure, each node's and companion's full output is written to
  `build/test-logs/<run>/<class>/<test>/<invocation>/attempt-N/`; with
  `-PkafkaSystemTestsKeepLogs=true`, for passing tests too.

## FIPS

FIPS tests (`@FipsEnabled`, tag `fips`) only run on a host with `/proc/sys/crypto/fips_enabled`
set to 1. The containers then run under the host kernel's FIPS mode with the image's crypto policy.

- SASL/PLAIN does not work on a FIPS host: Kafka's PLAIN client needs the JDK's SunSASL
  provider, which a JDK in FIPS mode may not enable. PLAIN tests skip there
  (`FipsUtils.assumeHostNotFips`).
- SCRAM and OAUTHBEARER work: Kafka ships their client and server providers.
- GSSAPI works through native Kerberos: on a FIPS host the runtime switches brokers and container
  clients to the system MIT krb5 libraries (`-Dsun.security.jgss.native=true`), re-enables the
  `JdkSASL` provider, and its MIT KDC issues the RFC 8009 enctypes the FIPS policy allows.

## Container runtime notes

The runtime works with Docker and Podman. Podman on macOS (podman machine) needed some care,
all handled by the runtime:

- Nodes are started one at a time, because the macOS socket forwarding loses requests sent in
  parallel; a request that is lost but executed later would leave a stray container on the
  cluster network. The runtime also checks for strays after every start and retries.
- Every container logs to a file (`json-file`), not to journald, whose rate limit drops lines.
- Containers, data volumes and networks are labelled and removed when the cluster stops,
  including leftovers of failed start attempts.
- Run long suites under `caffeinate -i` on macOS: a sleeping Mac freezes the VM mid-test.
- A loaded VM can stall without sleeping: its clock then falls behind the host (chronyd logs
  "System clock wrong by N seconds") and waits measured in the test JVM time out while nothing
  happened in the containers. Check `podman machine ssh 'journalctl | grep chronyd'` before
  chasing a timeout.
- The container runtime's API connections go stale when unused for a while (e.g. a wait that only
  talks to Kafka); `VerifiableConsumerGroup` pings the runtime before creating a container.
