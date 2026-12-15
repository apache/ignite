# Apache Ignite Integration Test Framework - Ducktests

The `ignitetest` framework provides basic functionality and services to write integration tests for Apache Ignite. This framework is built on top of the **ducktape** test framework.
* For core concepts, see the [ducktape source code](https://github.com/confluentinc/ducktape).
* For framework details, see the [ducktape documentation](https://ducktape.readthedocs.io/en/latest/index.html).
* To write a new ducktest, see [DEV_GUIDE.md](DEV_GUIDE.md).

### Repository Structure
All paths below are relative to `${IGNITE_HOME}/modules/ducktests/tests`:
* `./ignitetest/services`: Contains basic services and cluster orchestration logic.
* `./ignitetest/utils`: Contains testing helper utilities.
* `./ignitetest/tests`: Contains the actual integration test scenarios.
* `./checks`: Contains internal framework unit tests and style decorators.

---

## Quick Start (Local Docker Run)

Docker is used to emulate a distributed multi-node cluster environment where each individual container acts as a running cluster node.

### 1. Prerequisites
* **Docker** installed and running on your host system. A rootless daemon works too: the runner detects it and runs the `ducker` user as container root, which the daemon maps to you. Network fault tests then need the `iptables` and `sch_netem` kernel modules already loaded on the host, since a rootless container cannot load them.
* **Python 3.12** installed on your host system (required only for local environment scripts and development).

### 2. Prepare the Environment & Code
Execute these preparation steps from the root directory of your project:

> **WARNING:** Building and compiling the Apache Ignite project is strictly mandatory. You must run `mvn clean install` to generate the local Maven artifacts. Skipping this step will cause the Ignite service startup to fail with a `ClassNotFoundException`.

```bash
# 1. Change your current directory to the Ignite root
cd \${IGNITE_HOME}

# 2. Build and install Apache Ignite artifacts locally
mvn clean install -DskipTests

# 3. Build the Apache Ignite ducktests modules
./scripts/build-module.sh ducktests

# 4. Navigate into the ducktests directory
cd modules/ducktests/tests
```

### 3. Preparing the Local Environment
Run the following commands from your host system's shell inside `${IGNITE_HOME}/modules/ducktests/tests`:
```bash
# Create and activate an isolated development virtual environment
python3.12 -m venv ~/.virtualenvs/ignite-ducktests-dev
source ~/.virtualenvs/ignite-ducktests-dev/bin/activate

# Install core framework testing requirements and editable dependencies
pip install -r docker/requirements-dev.txt
pip install -e .
```

> If your environment is configured to look only at internal or restricted artifact registries, `pip install` may fail to find specific package versions.
>
> To resolve this, append the public PyPI mirror to your installation command:

```bash
pip install -r docker/requirements-dev.txt --extra-index-url https://pypi.org/simple
```

### 4. Run a Smoke Test
Run the test runner script by pointing it directly to a specific smoke test target. The script will automatically build the required container images, bring up the necessary nodes, and run the test scenario:

```bash
./docker/run_tests.sh -t ./ignitetest/tests/smoke_test.py::SmokeServicesTest.test_ignite_start_stop -n 3 --global-json '{"cluster_size": 2}'
```

### 5. What a Successful Run Looks Like
When the test runs successfully, your terminal output will display discovery logs followed by a clean execution matrix report:

```text
[INFO]: Discovered 1 tests to run
[INFO]: starting test run with session id 2026-06-25--004...
[INFO]: running 1 tests...
[INFO]: RunnerClient: ... SmokeServicesTest.test_ignite_start_stop: Running...
[INFO]: RunnerClient: ... SmokeServicesTest.test_ignite_start_stop: PASS
================================================================================
SESSION REPORT (ALL TESTS)
ducktape version: 0.13.0
run time:         6.554 seconds
tests run:        1
passed:           1
failed:           0
================================================================================
test_id:    ...SmokeServicesTest.test_ignite_start_stop
status:     PASS
```

### 6. Managing and Cleaning Containers
Always clean up and tear down active background nodes after your test runs finish to free up local resources:
```bash
# Display detailed help options and arguments
./docker/run_tests.sh --help

# Stop and remove all currently active ducker-ignite cluster nodes
./docker/clean_up.sh
```

---

## Local Development & Code Checks

See [DEV_GUIDE.md](DEV_GUIDE.md) for writing new ducktests.

To modify framework logic or contribute features locally without depending on Docker container environments, isolate your development runtime dependencies.

### 1. Activate the Local Environment
Run the following commands from your host system's shell inside `${IGNITE_HOME}/modules/ducktests/tests`:
```bash
# Activate an isolated development virtual environment
source ~/.virtualenvs/ignite-ducktests-dev/bin/activate
```

### 2. Running Linters and Unit Tests
```bash
# Execute local framework utility unit tests
pytest

# Enforce uniform codebase style rules
flake8
```

### 3. Running the CI Checks with tox (Optional)
CI runs the same checks through `tox`, each in a fresh virtual environment on Python 3.12. To repeat them locally:
```bash
pip install tox
tox
```

---

## Testing with Ignite Extensions

Some integration tests (such as CDC replication scenarios) require additional modules maintained in the separate [ignite-extensions](https://github.com/apache/ignite-extensions) repository.

### Setup Directory Structure
To run these tests, the `ignite-extensions` working directory **must** be checked out at the exact same filesystem level as your main `ignite` repository:
```text
 your-development-folder/
├──  ignite/            <- Checked out from the main ignite repository (${IGNITE_HOME})
└──  ignite-extensions/ <- Checked out from the ignite-extensions repository
```

### Building the Extensions
The target extension module must be compiled on your host before running the test suite. For example, to prepare the `cdc-ext` module:
```bash
cd ${IGNITE_HOME}/../ignite-extensions
mvn clean package -pl :ignite-cdc-ext -Pskip-docs -DskipTests
```
*Note: The local docker startup script automatically handles binding this directory inside the containers if the folder structure matches.*

---

## Global Parameters & Special Runs

You can modify test environments at execution time using global flags injected through the `--global-json` parameter.

#### Test Configuration

| Global Parameter Key | Definition | Example Configuration |
|---------------------|------------|----------------------|
| **cluster_size** | Controls the cluster size for tests. Overrides the default num_nodes value passed in the @cluster annotation. Default value is determined by the test framework. | ```{"cluster_size": 13}``` |
| **ignite_versions** | List of Ignite versions for testing. Tests run for each version in the list. Values are folder names in /opt/ (e.g., "ignite-dev" for master branch, "ignite-2.18.0" for release). Default is determined by test annotations. | ```{"ignite_versions": ["ignite-dev", "ignite-2.18.0"]}``` |
| **failure_detection_timeout** | Timeout in milliseconds for failure detection in discovery. Used to detect node failures in the cluster. Default value is 10000 ms (10 seconds). | ```{"failure_detection_timeout": 20000}``` |
| **disk_full_tests** | Boolean flag to run the reproducers in `disk_full_test.py`, which fill a disk volume of a server node and check what the node does. Default is False: the tests are ignored. | ```{"disk_full_tests": true}``` |

*Note on reproducers:* A test marked with `@reproducer("<global>")` runs only when that global is set to true; otherwise it is ignored. The mark is for tests that reproduce a behavior on demand and guard nothing on a regular run.

#### Security & Authentication

| Global Parameter Key | Definition | Example Configuration |
|---------------------|------------|----------------------|
| **ssl** | SSL configuration with nested parameters. Enabled flag controls SSL globally, params contains keystore configurations for different aliases (server, client, admin). *Paths beginning with a `/` resolve as absolute paths. Otherwise, files are read relative to `/mnt/service/shared/`.* | ```{"ssl": {"enabled": true, "params": {"client": {"key_store_jks": "client.jks", "key_store_password": "pwd", "trust_store_jks": "truststore.jks", "trust_store_password": "pwd"}}}}``` |
| **authentication** | Authentication configuration with nested parameters. Enabled flag controls authentication globally, username and password specify credentials. Default username is "ignite" and password is "ignite". | ```{"authentication": {"enabled": true, "username": "admin", "password": "secret"}}``` |

#### Performance & Monitoring

| Global Parameter Key | Definition | Example Configuration |
|---------------------|------------|----------------------|
| **gc** | Garbage collector to run nodes with, selectable independently for the `server` and `client` roles. Default is `G1` for both. See [Garbage Collector Selection](#garbage-collector-selection) below. | ```{"gc": {"server": "ZGC", "client": "SERIAL"}}``` |
| **jfr_enabled** | Boolean flag to enable Java Flight Recorder for performance profiling. Default is False. | ```{"jfr_enabled": true}``` |
| **safepoint_log_enabled** | Boolean flag to enable safepoint logging for debugging JVM behavior. Default is False. | ```{"safepoint_log_enabled": true}``` |
| **jmx_remote** | JMX remote monitoring configuration with nested parameters. Enabled flag controls remote JMX access, port specifies the listening port (default is 1098). | ```{"jmx_remote": {"enabled": true, "port": 1099}}``` |
| **metrics** | Metrics configuration with nested parameters. JMX metrics can be enabled, and OpenCensus metrics can be configured with period and port settings. Default period is 1000ms and default port is 8082. | ```{"metrics": {"jmx": {"enabled": true}, "opencensus": {"enabled": true, "period": 2000, "port": 8083}}}``` |

*Note on OpenCensus Telemetry:* To separate metrics from different tests, the `iin` label is injected into the configuration of each Ignite node. It can be used in downstream software like Grafana for precise filtration. The label contains a detailed dot-concatenated string representing the full namespace of the current test runner context (e.g., `discovery_test.DiscoveryTest.test_nodes_fail_not_sequential_zk.nodes_to_kill.2.load_type.ClusterLoad.ATOMIC.ignite_version.ignite-2.11.0`).

#### Framework Configuration

| Global Parameter Key | Definition | Example Configuration |
|---------------------|------------|----------------------|
| **NodeSpec** | Specifies the class to use for node specifications in Ignite services. Controls how Ignite nodes are configured and started. | ```{"NodeSpec": "myapp.services.MyNodeSpec"}``` |
| **AppSpec** | Specifies the class to use for application specifications in Ignite applications. Controls how Ignite applications are configured and started. | ```{"AppSpec": "myapp.services.MyAppSpec"}``` |
| **IgniteTestContext** | Class name for the test context implementation. Allows customization of test context behavior. | ```{"IgniteTestContext": "myapp.context.CustomTestContext"}``` |
| **project** | Project/fork name for version handling (e.g., "ignite", "fork"). Used to distinguish between different Ignite variants. Default is "ignite". | ```{"project": "fork"}``` |

#### Paths & Directories

| Global Parameter Key | Definition | Example Configuration |
|---------------------|------------|----------------------|
| **persistent_root** | Root directory for persistent storage in tests. Used for storing test data and logs. Default is typically the test working directory. | ```{"persistent_root": "/opt/ignite/test-data"}``` |
| **install_root** | Root directory for Ignite installation. Points to the base directory where Ignite is installed for testing. Default is typically "/opt/ignite". | ```{"install_root": "/opt/ignite-testing"}``` |

### Custom Ignites & Forks Testing
You can test arbitrary binary releases or custom compiled forks by overriding the execution path:
* **Binary releases:** Must be extracted to the `/opt` directory (e.g., `/opt/ignite-2.11.0`).
* **Source forks:** Must be located at `/opt` and compiled using `./scripts/build-module.sh ducktests`.

To use a custom directory path entirely, pass the `install_root` global configuration variable:
```bash
--global-json '{"install_root": "/custom_directory_path"}'
```

You can target specific cross-product version compatibility combinations inside test suites using the `@ignite_versions` decorator, or override them dynamically during running execution:

```bash
# Runs tests only against versions '2.8.1' and 'dev'
--global-json '{"ignite_versions":["2.8.1", "dev"]}'

# Specifies a custom product prefix ('fork') to execute tests across 'ignite-2.8.1', 'fork-2.8.1', and 'fork-dev'
--global-json '{"project": "fork", "ignite_versions": ["ignite-2.8.1", "2.8.1", "dev"]}'
```


### Garbage Collector Selection

The collector is chosen with the `gc` global. It is *mutually-exclusive group replacement*: a collector and the tuning flags that are meaningful for it travel together, so selecting one swaps the whole group. This is why it cannot be done by passing `-XX:+UseZGC` in `jvm_opts` — that leaves two selectors on the command line and the JVM aborts at startup with "Multiple garbage collectors selected".

Three shapes are accepted:

```bash
# Both roles
--global-json '{"gc": "ZGC"}'

# Servers only; clients keep the default
--global-json '{"gc": {"server": "ZGC"}}'

# Per role
--global-json '{"gc": {"server": "ZGC", "client": "SERIAL"}}'

# Raw JVM options -- escape hatch, bypasses the registry and its validation
--global-json '{"gc": {"server": ["-XX:+UseZGC", "-XX:SoftMaxHeapSize=2G"]}}'
```

Profile names are case-insensitive (`"zgc"` == `"ZGC"`). An unknown name fails immediately with the list of valid names rather than silently falling back.

| Profile | Options set |
|---------|-------------|
| **G1** (default) | `-XX:+UseG1GC`, `-XX:MaxGCPauseMillis=100`, `-XX:ConcGCThreads`, `-XX:ParallelGCThreads`, `-XX:+UseStringDeduplication` |
| **PARALLEL** | `-XX:+UseParallelGC`, `-XX:ParallelGCThreads` — deliberately no `MaxGCPauseMillis`, which would flip ParallelGC into adaptive pause-goal sizing |
| **SERIAL** | `-XX:+UseSerialGC` |
| **ZGC** | `-XX:+UseZGC`, `-XX:ConcGCThreads`, `-XX:ParallelGCThreads` |
| **SHENANDOAH** | `-XX:+UseShenandoahGC`, `-XX:ConcGCThreads`, `-XX:ParallelGCThreads` — OpenJDK builds only, absent from Oracle JDK |

`-XX:+UseStringDeduplication` is part of the G1 profile because it is G1-only through JDK 17; it is not applied under any other collector.

**Roles** are determined semantically, not by service class: a service is a `server` only if it is a full Ignite node that is not in client mode. Client-mode `IgniteService`s, application services, thin clients, thin JDBC and the Kafka-CDC `kafka-to-ignite` utility all resolve as `client`.

**Precedence**, lowest to highest:

```
G1 default  <  gc global for the role  <  jvm_opts passed by the test
```

Caveats:
* A service constructed with `merge_with_default=False` drops every default, so the `gc` global does not reach it — its collector comes from `jvm_opts` alone. A warning is logged when this happens.
* The raw-list form is used verbatim and is *not* validated, so two selectors in one list still reach the JVM.
* Conflicting selectors from any other route raise a Python exception when the service is constructed, rather than failing later in a remote JVM.

### Diagnostics & Performance Utilities
```bash
# Enable Java Flight Recorder (JFR) tracing
--global-json '{"jfr_enabled": true}'

# Enable JVM Safepoints performance logging
--global-json '{"safepoint_log_enabled": true}'

# Run servers under ZGC and clients under SerialGC
--global-json '{"gc": {"server": "ZGC", "client": "SERIAL"}}'
```

### Demo Mode (Breakpoints)

Scenarios can be frozen at named breakpoints, so a cluster can be shown to an audience in exactly that state and then resumed. Ducktape runs the test inside `ducker01` with stdin closed, so the keyboard lives in a second terminal.

Terminal 1 - run the test with the `demo_pause` global:
```bash
./docker/run_tests.sh -n 12 -gj '{"demo_pause": "*"}' \
  -t ./ignitetest/tests/mdc/partition_resilience_test.py::MdcPartitionResilienceTest.test_mdc_cluster_partition_resilience
```

Terminal 2 - drive the breakpoints:
```bash
python docker/demo_console.py
```

At every breakpoint the console prints the step, the elapsed time, every service node with its liveness, the live network state (netem delays and partition drops as they are actually applied), and ready-to-paste commands for entering nodes and reading their logs and configs. `Enter` continues, `c` runs the rest unattended, `a` aborts the test.

While paused the cluster keeps running and any network impairment stays in effect, so nodes can be inspected freely:
```bash
./docker/ducker-ignite ssh ducker03
docker exec ducker03 bash -c "tail -n 50 /mnt/service/logs/ignite*.log"
docker exec ducker03 cat /mnt/service/config/ignite-config.xml
```

The console is optional - the test communicates through files under `<repository root>/.ducktests-demo`, which is shared with the host by the same bind mount that carries the repository into the containers. Each file is a simple signal - its presence is the command, its content (where any) is the data:

| File | Meaning |
|------|---------|
| `paused.txt` | The banner of the breakpoint currently held, human readable. |
| `paused.json` | The same banner plus run metadata, for the console to read. |
| `continue-<N>` | Resume breakpoint `N`, where `N` is the number shown in the banner's `PAUSED N` line. The banner itself prints the exact `touch` command to paste. |
| `continue-all` | Resume and skip every remaining breakpoint. |
| `abort` | Fail the test and tear down the cluster. |

```bash
cat .ducktests-demo/paused.txt      # read the banner of the breakpoint currently held
touch .ducktests-demo/continue-3    # resume breakpoint 3 (the number matches PAUSED 3 in the banner)
touch .ducktests-demo/continue-all  # resume and skip the remaining breakpoints
touch .ducktests-demo/abort         # fail the test and tear down
```

Both sides find that directory on their own, so by default nothing has to be configured. `demo_pause_dir` overrides it - but the two sides name the same directory differently, since the test runs inside `ducker01`, where the repository is mounted at `/opt/ignite-dev`, while the console runs on the host. Override it and the console has to be pointed at the host side of it:
```bash
./docker/run_tests.sh -gj '{"demo_pause": "*", "demo_pause_dir": "/opt/ignite-dev/.demo"}' -t ./ignitetest/tests/<some_test.py>

python docker/demo_console.py -d .demo
```

Breakpoints are added to a test with `self.pause("name", mdc, net)` and cost nothing when the global is absent, which is how they stay in the tests without affecting CI. Run one test at a time in demo mode (no `--max-parallel`): a single control directory holds one breakpoint at a time.

A held test reports nothing back to ducktape, which kills a session it has heard nothing from for `--test-runner-timeout` (30 minutes by default) - and that budget is measured from the construction of the test (setup included), which is deliberately conservative: ducktape's kill timer is actually reset by the last client event before the pause, which fires after setup, so the real window is longer. Breakpoints therefore auto-continue while the runner is still waiting, shortening themselves below `demo_pause_timeout_sec` when there is not enough of the budget left and saying so in the test log. For a demo that needs longer, raise the runner timeout too (milliseconds):
```bash
./docker/run_tests.sh -n 12 --test-runner-timeout 7200000 \
  -gj '{"demo_pause": "*", "demo_pause_timeout_sec": 1800}' \
  -t ./ignitetest/tests/mdc/partition_resilience_test.py
```

| Global Parameter Key | Definition | Example Configuration |
|---------------------|------------|----------------------|
| **demo_pause** | Which breakpoints stop the scenario. Absent or `false` disables them all (the default); `true` or `"*"` stops at every one; a list or comma separated string stops only at the named ones, matched case insensitively. | ```{"demo_pause": "split-brain,healed"}``` |
| **demo_pause_timeout_sec** | How long one breakpoint may hold the scenario before it resumes on its own. Default is 600, and it is capped by what is left of `--test-runner-timeout`. | ```{"demo_pause_timeout_sec": 1800}``` |
| **demo_pause_dir** | Control directory shared with the host, named as the test sees it - inside the containers the repository is `/opt/ignite-dev`. Default is `<repository root>/.ducktests-demo`; anything else has to be passed to the console as well, with `-d` and the host path. | ```{"demo_pause_dir": "/opt/ignite-dev/.demo"}``` |

### Security Settings
```bash
# Enable built-in authentication overrides
--global-json '{"authentication": {"enabled": true, "username": "custom_user", "password": "custom_password"}}'

# Enable default SSL/TLS configurations
--global-json '{"ssl": {"enabled": true}}'
```

To supply precise keystores for explicit communication roles, use detailed layout arrays:
```json
{
  "ssl": {
    "enabled": true,
    "params": {
      "server": { "key_store_jks": "server.jks", "key_store_password": "pwd", "trust_store_jks": "truststore.jks", "trust_store_password": "pwd" }
    }
  }
}
```
*Paths beginning with a `/` resolve as absolute paths. Otherwise, files are read relative to `/mnt/service/shared/`.*

For more information about ssl in ignite you can check this link: [SSL in ignite](https://ignite.apache.org/docs/latest/security/ssl-tls)

### Prometheus & JMX Metrics Exporters
To configure external scraping agents (like Prometheus or Zabbix) to systematically track container telemetry, apply tracking labels.

In case of docker you might want ask it to assign the same IP addresses to containers each time it is invoked. This way you will be able to create a static config file for your metrics scraper. To do so use the `--subnet` parameter for the `./docker/run_tests.sh` script as:

```bash
./docker/run_tests.sh --subnet 170.20.0.0/16
```


Pass the following telemetry properties to open standard scrape ports:
```json
{
  "jmx_remote": { "enabled": true, "port": 1098 },
  "metrics": {
    "jmx": { "enabled": true },
    "opencensus": { "enabled": true, "port": 8082 }
  }
}
```
To separate metrics from different tests, the `iin` label is used. It can be utilized in downstream software like Grafana for precise filtration.

The label contains a detailed **test id** string composed of the dot-concatenated test package name, test class name, test method name, and name/value pairs for all parameters:

`discovery_test.DiscoveryTest.test_nodes_fail_not_sequential_zk.nodes_to_kill.2.load_type.ClusterLoad.ATOMIC.ignite_version.ignite-2.11.0`

**Implementation note:** The `ignite-opencensus` metrics module uses the `iin` label to expose the `IgniteInstanceName` cluster configuration parameter. The `ducktests` engine exploits this behavior by injecting the exact *test id* directly into the configuration of each Ignite node started within that test scope.

```yaml
# Sample host prometheus.yml scrape job configuration
scrape_configs:
  - job_name: 'ducktests'
    static_configs:
      - targets: ['172.20.0.2:8082', '172.20.0.3:8082', '172.20.0.4:8082']
```

---

## Consistency Tests

Consistency tests check whether the results clients observed can occur under a chosen
consistency model. It runs transactions, records what the clients sent and received,
and checks whether the model allows that history. For example, if one transaction writes
two keys and another reads both, the two returned values show whether the reader observed
both new values, both old values, or a mix of the two.

The test has four parts.

| Component | What it does |
|---|---|
| Workload | Runs transactions against Ignite. A load profile generates a mix of operations. Directed cases arrange specific overlaps and call orders. |
| History recorder | Records transaction starts and outcomes, including the values clients read. The history preserves the order in which the events were recorded. |
| History checker | Elle looks for dependencies between transactions and reports cycles or other observations the selected model forbids. Ducktests uses Elle 0.2.8 on Java 21. |
| Ducktests runner | Starts the cluster and client, verifies replica agreement with `idle_verify`, runs the checker, and reports the verdict and the evidence behind it. |

### Stable Transaction Test

The stable test uses three servers and one thick client. It runs pessimistic serializable
transactions on an in-memory cache with one backup and fully synchronous writes.

Each append adds a unique token to a list. A read returns the list the client observed.
These values let Elle identify which writes a read saw and in what order. The client
runs the configured load, follows it with directed cases on fresh keys, and reads all
touched keys at the end. The directed cases include competing appends, repeat reads,
reads of both keys of a write, and reads around rollback.

Elle checks the combined history twice. **Serializability** requires a serial order that
explains the results. **Strict serializability** also requires that when one transaction
finishes before another starts, the serial order puts the finished transaction first.
The report gives a verdict for each model.

### Running in Docker

From `modules/ducktests/tests`, run the stable-cluster test. The Docker image includes
Elle and its Java runtime. Leave room for the default 8 GB checker heap and JVM overhead
on the client's host. Elle runs after Ducktests checks the replicas and stops the servers.

```bash
./docker/run_tests.sh -t ./ignitetest/tests/consistency/transaction_consistency_test.py::TransactionConsistencyTest.test_serializable_transactions -n 5
```

Run the checker self-test to see how Elle handles known histories. The fixtures include
valid transactions and planted anomalies such as lost updates, reads of aborted writes,
and stale reads after a completed write. The self-test checks the reported anomaly and
the transaction that witnesses it. Use it to learn what the checker prints and where to
find the relevant operations before investigating a live failure. A passing self-test
means the checker reported the expected results, including the expected failures on
anomalous histories.

```bash
./docker/run_tests.sh -t ./ignitetest/tests/consistency/checker_self_test.py::CheckerSelfTest.test_checker_self_test \
  -n 2 --global-json '{"consistency_checker_self_test": true}'
```

### Running on a Stand

1. Choose `CHECKER_HOME` on the host that runs the client. Ducktests uses
   `/opt/consistency-checker` by default. Put a Java 21 JDK in `$CHECKER_HOME/jdk`
   and the Elle libraries in `$CHECKER_HOME/lib`. From `modules/ducktests/tests`,
   use the checker's POM to fetch the libraries into that directory.

   ```bash
   CHECKER_HOME=/opt/consistency-checker
   mvn -f docker/checker/pom.xml dependency:copy-dependencies -DoutputDirectory="$CHECKER_HOME/lib"
   ```

2. From `modules/ducktests/tests`, start ducktape with your stand's cluster file.
   Use the same `CHECKER_HOME` value in the shell that starts ducktape. The
   `consistency.checker_home` global tells Ducktests where to find the installation
   on the client's host. Set it when you choose a custom directory.

   ```bash
   ducktape --cluster-file /path/to/cluster.json \
     --globals "{\"consistency\":{\"checker_home\":\"$CHECKER_HOME\"}}" \
     ./ignitetest/tests/consistency/transaction_consistency_test.py::TransactionConsistencyTest.test_serializable_transactions
   ```

### Global Parameters

These settings go under the `consistency` key of `--global-json` in Docker or
`--globals` with ducktape. The timed load ends when it reaches the configured time or
transaction limit. The directed cases and final reads run afterward.

| Key | Default | What it controls |
|---|---|---|
| `duration_sec` | `240` | Load time in seconds. The timer starts when Ducktests sees the first recorded invocation. |
| `load_mode` | `FixedRps` | `FixedRps` limits the start rate. `FullSpeedRps` starts a transaction whenever a worker is ready. |
| `tx_per_sec` | `4000` | Maximum starts per second across all workers in `FixedRps` mode. |
| `tx_budget` | `0` | Maximum starts during the timed load. Use `0` for no cap. |
| `profile` | `uniform` | `uniform` chooses active keys equally. `hot_keys` sends about 80% of choices to the hottest tenth of active keys. |
| `max_appends_per_key` | `32` | Appends issued before the workload replaces a key. The hot profile chooses a limit from 1 to this value for each new key. |
| `seed` | `0` | Seed for key and operation choices. Worker timing can still vary between runs. |
| `retain_history` | `false` | Keep `history.edn` after a passing run for replay. |
| `checker_home` | `/opt/consistency-checker` | `CHECKER_HOME` on the client's host. |
| `checker_heap` | `8g` | Maximum Java heap for one checker process. |
| `checker_timeout_sec` | `600` | Time limit in seconds for each checker mode. |
| `strict_events` | `false` | Fail on unclassified Ignite log entries or client exceptions. |

This JSON sets every consistency parameter. It keeps the history so you can
replay the checker or compare workload profiles. The Ducktests setting `jfr_enabled`
goes at the top level.

```json
{
  "consistency": {
    "duration_sec": 240,
    "load_mode": "FixedRps",
    "tx_per_sec": 4000,
    "tx_budget": 150000,
    "profile": "uniform",
    "max_appends_per_key": 32,
    "seed": 0,
    "retain_history": true,
    "checker_home": "/opt/consistency-checker",
    "checker_heap": "8g",
    "checker_timeout_sec": 600,
    "strict_events": false
  },
  "jfr_enabled": false
}
```

### Reading the Result

Start with `verdict` and `reason`, then check `idleVerify` and `checkerVerdicts`.
Use `stopReason`, `transactionsStarted`, and `loadDurationMs` to confirm that the
planned load ran. `historyWriteError`, `unreadKeys`, and `missingFinalReads` show
whether the run collected the history and final reads it needed.

The example shows selected fields from a run that ended at its transaction budget.
The final reads covered all 5,917 touched keys.

```json
{
  "verdict": "PASS",
  "stopReason": "budget",
  "transactionsStarted": "150000",
  "idleVerify": "PASS",
  "checkerVerdicts": {"serializable": "PASS", "strict": "PASS"},
  "historyStatistics": {
    "touchedKeys": 5917,
    "finalReadKeys": 5917,
    "missingFinalReads": 0,
    "scenarioCoverage": {
      "competing_appends": {"count": 1},
      "read_own_write": {"count": 1799},
      "pair_read_different_primaries": {"count": 1}
    }
  }
}
```

`scenarioCoverage` lists the qualifying observations for each directed case. A witness
includes the roles and process IDs, operations, observed values and outcomes. Its
zero-based indices identify the corresponding events in `history.edn`. Call markers such
as `issued0` and `returned0` give the client times for issuing and finishing operation 0. If a required case has a count of
zero, read `missingScenarios` to see which call, outcome or placement was missing.

Use these fields to interpret the workload.

| What you want to check | What to look at and what to do next |
|---|---|
| Transactions contended for the same key | `sameKeyOverlapPairs` counts overlapping transactions on a shared key, including pairs of readers. For competing writes, inspect the `competing_appends` witness and its observed lists. Use `hot_keys` to generate more same-key contention during the timed load. |
| A transaction repeated a read or read its own append | Both lists should agree in `repeat_read`. In `read_own_write`, the second read should include the appended token. The `read_own_write` count also includes matching transactions from the timed workload. |
| Transactions wrote to more than one primary | `multiWritePrimaryCommits` counts successful timed transactions whose write keys had different primary owners. Increase the time or budget if you want to collect more samples. The `pair_read_same_primary` and `pair_read_different_primaries` witnesses show both lists read by one transaction and the owners for the write keys. |
| Two transactions accessed both keys | Use `competing_pair_writes` to compare the order of the writers' tokens in both lists. In `cross_key_read_first` and `cross_key_write_first`, check which operations the clients reached and whether a conflicting transaction rolled back. |
| A reader accessed a key during a write or rollback | In `intermediate_read`, the reader can see both new tokens or neither. Seeing only the first exposes an intermediate version. In `read_around_rollback`, the rolled-back token should be absent from both reads. |
| A reader observed an earlier completed write | `readsWithEarlierCommittedAppend` counts reads that saw an append acknowledged before the reader started. In `same_key_real_time`, the writer finishes before the reader starts, so strict serializability requires the reader to see its append. In `cross_key_real_time`, the reader overlaps the first writer, which finishes before the second writer starts. The reader must see the second writer's token to link the two keys. |
| The client kept up with the load | Check `historyQueueWaits` and `historyQueueWaitNanos` for pauses while the recorder caught up. Reduce `tx_per_sec` in `FixedRps` mode if queue waits are changing the timing you want to exercise. Compare profiles at the same seed and transaction budget. |

Changing the profile or rate changes the timed workload. A missing directed observation
needs the case's trace and the client and server logs. For client profiling, set
`jfr_enabled` alongside the `consistency` key. Ducktests collects the recording
from the client's `jfr` directory.

| Verdict | Next step |
|---|---|
| `PASS` | Review the coverage and timing for the workload you wanted to exercise. Set `retain_history` to replay a passing run. |
| `FAIL` | Read `reason` and open the failing check's output. For an Elle finding, follow the transaction indices into the history to see the operations and values. For a replica conflict, read the `idle_verify` output. |
| `INCOMPLETE` | Read `reason` for missing evidence, such as a required scenario observation, a final read or a replica check. Inspect the corresponding trace or node log before rerunning. |
| `NO_VERDICT` | Read the checker diagnostic. If it timed out or ran out of memory, give it more time or heap, or reduce the transaction budget. |

A supported finding yields `FAIL` even when some run evidence is missing. A history
write error prevents Elle's result from establishing a violation. Replica conflicts
can still fail the run.

For example, a reader starts after a write has finished and returns the old value.
An order that puts the reader first can satisfy serializability. Strict serializability
requires the completed write to come first, so that same history can report the following
outcome.

```json
{
  "verdict": "FAIL",
  "checkerVerdicts": {"serializable": "PASS", "strict": "FAIL"},
  "reason": "strict: [:G-single-item-realtime]"
}
```

In Ducktape's results, open the client service's logs for `history.edn`, the directed
call trace (`scenarios.json`), key placement (`placement.txt`), and the checker output
(`checker-serializable.txt`, `checker-strict.txt`, and Elle's files under `elle/`). A
passing run keeps `history.edn` when `retain_history` is enabled.

### Rerunning the Checker on a Kept History

On the client's host, use an empty working directory. Set `IGNITE_HOME` to your Ignite checkout,
`CHECKER_HOME` to the checker's directory and `HISTORY` to the absolute path of the saved history.

```bash
mkdir -p classes
for mode in serializable strict; do
  "$CHECKER_HOME/jdk/bin/java" -Xmx8g -Djava.awt.headless=true -cp "$CHECKER_HOME/lib/*" \
    clojure.main "$IGNITE_HOME/modules/ducktests/tests/ignitetest/services/utils/elle/checker.clj" \
    "$mode" "$HISTORY" "elle/$mode" completed
done
```

For a history captured after the client was interrupted, use `interrupted` in place of `completed`.

---

## Distributed Remote Environments

The underlying `ducktape` execution orchestrator allows running these exact suites on production clusters, managed infrastructure, Kubernetes (K8s), Vagrant, Mesos, or Cloud environments.

### Requirements
* Ensure target remote cluster node configurations align with base OS images. Refer to `./docker/Dockerfile` for underlying software, storage routing setup, and platform software prerequisites.

### Execution
Trigger remote integration test execution loops via explicit command wrappers:
```bash
ducktape --results-root=./results --cluster-file=./cluster.json --repeat 1 --max-parallel 16 ./modules/ducktests/tests/ignitetest
```
