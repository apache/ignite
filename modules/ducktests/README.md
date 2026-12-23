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
consistency model. Each test runs transactions, records what the clients sent and received,
and checks whether the model allows that history. For example, if one transaction writes
two keys and another reads both, the two returned values show whether the reader observed
both new values, both old values, or a mix of the two.

The test has four parts.

| Component | What it does |
|---|---|
| Workload | Generates random transactions. A profile controls which keys workers choose and when they replace them. |
| History recorder | Records transaction starts and outcomes, including the values clients read. The history preserves the order in which the events were recorded. |
| History checker | Elle looks for dependencies between transactions and reports cycles or other observations the selected model forbids. Ducktests uses Elle 0.2.8 on Java 21. |
| Ducktests runner | Starts the cluster and client, verifies replica agreement with `idle_verify`, runs the checker, and reports the verdict and the evidence behind it. |

### Stable Transaction Test

The stable test uses three servers and one thick client. It runs pessimistic serializable
transactions on an in-memory cache with one backup and fully synchronous writes.

Each append adds a unique token to a list. A read returns the list the client observed.
These values let Elle identify which writes a read saw and in what order. The client
runs the configured load, waits for all workers to finish, then reads every
key used in the load, including keys that have left the active pool.

Ducktests measures which transactions overlapped and what the reads returned.
Elle checks the history, including the final reads, twice. **Serializability** requires a serial order that
explains the results. **Strict serializability** also requires that when one transaction
finishes before another starts, the serial order puts the finished transaction first.
The report gives a verdict for each model. The strict check tests a hypothesis.
Whether Ignite guarantees this real-time order across transactions on different
keys remains an open question.

### Running in Docker

From `modules/ducktests/tests`, run the stable-cluster test. The Docker image includes
Elle and its Java runtime. Leave room for the default 8 GB checker heap and JVM overhead
on the client's host. Elle runs after Ducktests checks the replicas and stops the servers.

```bash
./docker/run_tests.sh -t ./ignitetest/tests/consistency/transaction_consistency_test.py::TransactionConsistencyTest.test_serializable_transactions -n 5
```

The default load lasts four minutes. Allow extra time for cluster startup,
final reads, replica verification and both Elle checks.

Run the checker self-test to see how Elle handles known histories. The fixtures include
valid transactions and planted anomalies such as lost updates, reads of aborted writes,
and stale reads after a completed write. The self-test checks the reported anomaly and
the transaction that witnesses it. Use it to learn what the checker prints and where to
find the relevant operations before investigating a live failure. A passing self-test
means the checker reported the expected results, including the expected failures on
anomalous histories.

Open `checker-self-test/` in the test results for the input histories and
diagnostics. The test log names the directory for each case, such as
`case-00-correct/`. It contains `checker-serializable.txt` and `checker-strict.txt`
when both models ran.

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
transaction limit. Final reads run afterward.

| Key | Default | What it controls |
|---|---|---|
| `duration_sec` | `240` | Load time in seconds. The timer starts when Ducktests sees the first recorded invocation. |
| `load_mode` | `FixedRps` | `FixedRps` limits the start rate. `FullSpeedRps` starts a transaction whenever a worker is ready. |
| `tx_per_sec` | `4000` | Maximum starts per second across all workers in `FixedRps` mode. |
| `tx_timeout_ms` | `5000` | Timeout in milliseconds for each transaction, including final reads. Must be a positive integer. |
| `tx_budget` | `0` | Maximum starts during the timed load. Use `0` for no cap. |
| `threads` | `50` | Number of concurrent workers in the client JVM. |
| `keys` | `100` | Number of active keys shared by all workers. |
| `max_tx_length` | `4` | Maximum key choices per transaction. A choice can produce two operations. |
| `write_percent` | `50` | Percentage chance that a choice adds an append after the read. |
| `random_order` | `false` | Use the order in which the worker drew the keys. The default sorts by key to reduce lock conflicts. |
| `rollback_percent` | `0` | Percentage chance of rolling back a timed transaction after executing its operations. Final reads always attempt to commit. |
| `profile` | `uniform` | How the timed load chooses and replaces keys. See [Workload Profiles](#workload-profiles). |
| `max_appends_per_key` | `32` | Upper limit on the number of appends the workload can plan for one key. |
| `seed` | `0` | Seed for key and operation choices. Worker timing can still vary between runs. |
| `retain_history` | `false` | Keep `history.edn` after a passing run for replay. |
| `checker_home` | `/opt/consistency-checker` | `CHECKER_HOME` on the client's host. |
| `checker_heap` | `8g` | Maximum Java heap for one checker process. |
| `checker_timeout_sec` | `600` | Time limit in whole seconds for each checker mode. Must be positive. |
| `diagnostics` | `false` | Collect [framework diagnostics](#framework-diagnostics) for the generator, start intervals and history queue. |
| `strict_events` | `false` | Fail on unclassified Ignite log entries or client exceptions. |

#### How a Transaction Is Generated

1. The worker draws the number of key selections uniformly from 1 through
   `max_tx_length`. Each selection can choose a key the worker already selected.
2. For each selection, the workload profile picks a slot in the active pool.
   The worker always plans a read. `write_percent` sets the chance of adding
   an append to the same key. An append writes the list returned by that read
   with a new token at the end.
3. By default, the worker sorts the operations by key to reduce the risk of
   deadlocks. Operations on the same key keep their relative order.
   With `random_order=true`, the worker follows the original selection order.
4. The worker uses `rollback_percent` to decide whether to roll back the
   transaction. This choice also applies to read-only transactions.
   After all operations succeed, it calls `tx.rollback()` or `tx.commit()`.

Suppose the worker picks `B`, `A`, then `B` and plans an append only on the
first selection. With the default ordering, three selections produce four
cache operations. Each line inside the transaction represents one selection.

```text
BEGIN
  read A [1]
  read B [2] -> append 3 to B
  read B [2 3]
COMMIT
```

The last read sees the transaction's own append. With `random_order=true`,
the read of `A` would fall between the two reads of `B`.

#### Workload Profiles

With the default pool of 100 keys, the profiles work as follows.

| Profile | How the client chooses a key | When the client replaces it |
|---|---|---|
| `uniform` | Each of the 100 keys has a 1% chance on every choice. | After `max_appends_per_key` planned appends (32 by default). |
| `hot_keys` | 80% of choices go to 10 hot keys, split equally among them. The other 90 keys share the remaining 20%. | Each key gets a random limit from 1 through `max_appends_per_key`. When a hot key reaches its limit, its replacement is also hot. |

For a custom pool, the hot group contains one tenth of the active keys,
rounded down, with a minimum of one. A single active key gets every choice.
Both profiles count appends when the client plans them. For example, if a key
has one append left, planning that append replaces the key for future choices
even if the transaction fails before the put.

Suppose transaction A just read a key that is still active. With `uniform`,
transaction B has a 1% chance of picking that key on its next choice. With
`hot_keys`, the chance is 8% if A read a hot key. This makes it more likely that concurrent
transactions access the same key or that one transaction picks a key twice.

To compare profiles, run each with the same seed and transaction budget.
Check `sameKeyOverlapPairs` for concurrent access and
`transactionsWithRepeatedKeys` for repeats within a transaction. See
[History Metrics](#history-metrics) for a worked example.

#### Example Configuration

This JSON sets every consistency parameter. It keeps the history so you can
replay the checker or compare workload profiles. The Ducktests setting `jfr_enabled`
goes at the top level.

```json
{
  "consistency": {
    "duration_sec": 240,
    "load_mode": "FixedRps",
    "tx_per_sec": 4000,
    "tx_timeout_ms": 5000,
    "tx_budget": 0,
    "threads": 50,
    "keys": 100,
    "max_tx_length": 4,
    "write_percent": 50,
    "random_order": false,
    "rollback_percent": 0,
    "profile": "uniform",
    "max_appends_per_key": 32,
    "seed": 0,
    "retain_history": true,
    "checker_home": "/opt/consistency-checker",
    "checker_heap": "8g",
    "checker_timeout_sec": 600,
    "diagnostics": false,
    "strict_events": false
  },
  "jfr_enabled": false
}
```

### Reading the Result

Start with `verdict` and `reason`. Ducktests logs the report in `test_log.info`
before checking the verdict. The first matching rule determines the result.

1. `FAIL` means a check found a model violation, a replica conflict or a
   disallowed event. A history write error invalidates findings from that
   history. An independent replica conflict can still fail the run.
2. `INCOMPLETE` means required evidence is missing, such as a final read or
   a complete replica check.
3. `NO_VERDICT` means the evidence is available but at least one Elle check
   could not reach a conclusion.
4. `PASS` means both Elle checks and all other required checks passed.

For any result other than `PASS`, [investigate each issue](#how-to-investigate-a-failure).
After a pass, check whether the [history metrics](#history-metrics) show the
transaction patterns you wanted to test.

`loadServers` shows how many servers the client saw before the first transaction.
The test needs all three at that point and checks that all three server processes
are alive before and after `idle_verify`. `idleVerify` reports replica agreement, and
`checkerVerdicts` gives the result of each Elle model.
When `strictOnlyFailure` is true, the ordinary check passed and the strict
check failed. Inspect the real-time ordering assumption and the events in
`checker-strict.txt`.

#### Run Summary

Suppose `tx_budget` is 2. Transaction A appends to two keys with different
primary owners. Transaction B starts before A commits, waits for A to commit,
then reads both tokens and commits. If the final reads and all checks pass,
the report includes these fields.

```json
{
  "verdict": "PASS",
  "stopReason": "budget",
  "transactionsStarted": "2",
  "issues": [],
  "idleVerify": "PASS",
  "checkerVerdicts": {"serializable": "PASS", "strict": "PASS"},
  "historyStatistics": {
    "finalReads": {
      "touchedKeys": 2,
      "finalReadKeys": 2,
      "missingFinalReads": 0,
      "finalReadRatio": 1
    },
    "workloadCoverage": {
      "visibility": {
        "pairReads": 1,
        "multiPrimaryPairReads": 1,
        "multiPrimaryPairRatio": 1,
        "allVisible": 1,
        "noneVisible": 0,
        "someVisible": 0
      }
    }
  }
}
```

##### Why did the load stop?

Here, `stopReason` is `budget` because starting B used up the transaction
budget. Each start adds one to `transactionsStarted`, even if the
transaction later rolls back. If the time limit expires first, `stopReason` is
`duration`.

The client waits for the last timed transactions to finish before it starts
the final reads. `loadDurationMs` includes that wait.

##### Which transactions do the outcome counts include?

The top-level counts cover the timed load and final reads.
Each commit adds one to `ok`. A known failure or rollback adds one to `fail`.
If the client cannot tell whether a commit succeeded, it adds one to `info`.

For example, if the client deliberately rolls back a transaction, it adds one
to `fail` even when the rollback succeeds. For the timed load alone, see `historyStatistics.progress.outcomes` below.

##### Did the final reads cover every key?

In the example, A and B touched the same two keys
(`historyStatistics.finalReads.touchedKeys`). Successful final reads covered both
(`finalReadKeys`), so `missingFinalReads` is zero.

The client reads up to ten keys in one final transaction. If a batch of ten
fails once and succeeds on retry, `finalReadOutcomes` records one `fail` and
one `ok`. The successful retry adds ten to `finalReadKeys`. If both attempts
fail, the top-level `unreadKeys` lists the keys in that batch.

If the recorder cannot save the full history, `historyWriteError` is `true`
and `stopReason` is `history_write_error`, even with diagnostics off.

#### How to Investigate a Failure

1. Find `Consistency results:` in `test_log.info`. Read `verdict` and
   `reason`, then follow each entry in `issues`. Each has a `status`,
   `category` and `reason`. For example, a confirmed replica conflict and a
   timeout in the strict check give `FAIL` with both of these entries.

   ```json
   [
     {"status": "FAIL", "category": "REPLICA_CONFLICT", "reason": "idle_verify: conflict partitions has been found: [hashConflicts=1]"},
     {"status": "NO_VERDICT", "category": "CHECKER_TIMEOUT", "reason": "strict: timed out (exit 124)"}
   ]
   ```

2. Use the category to locate the evidence. Client files are under the
   `IgniteApplicationService` node's `logs/` directory in the test results.

   | Status | Category | Where to look |
   |---|---|---|
   | `FAIL` | `SERIALIZABILITY`, `STRICT_SERIALIZABILITY` | Open `checker-serializable.txt` or `checker-strict.txt`. Find the anomaly and its event indices. |
   | `FAIL` | `REPLICA_CONFLICT` | Search `test_log.debug` for `Output of command --cache idle_verify`. Compare the reported partitions with `placement.txt`. |
   | `FAIL` | `FORBIDDEN_EVENT`, `UNCLASSIFIED_EVENT` | Check the named node's `ignite.log` and `console.log`. Unclassified events appear in `warnings.txt` and fail the run only with `strict_events=true`. |
   | `INCOMPLETE` | `CLUSTER_STATE`, `CLUSTER_SHUTDOWN` | Compare `loadServers` and the live server counts around `idle_verify`. Check server logs for lost partitions or shutdown errors. |
   | `INCOMPLETE` | `HISTORY_RECORDING`, `FINAL_READS` | Look for a writer failure, an unmatched invocation in `history.edn` or keys in `unreadKeys`. |
   | `INCOMPLETE` | `REPLICA_VERIFICATION` | Check the exit code and skipped partitions in the `idle_verify` output. |
   | `INCOMPLETE` | `LOG_COLLECTION`, `REPORT_COLLECTION` | Check the file or result marker named in the reason and the SSH command in `test_log.debug`. |
   | `NO_VERDICT` | `CHECKER_SETUP` | Check the client directory, permissions and script transfer. |
   | `NO_VERDICT` | `CHECKER_TIMEOUT`, `CHECKER_OOM` | Check the mode's output. Consider increasing `checker_timeout_sec` or `checker_heap`, or reducing `tx_budget`. |
   | `NO_VERDICT` | `CHECKER_ERROR`, `CHECKER_UNKNOWN` | Check the process error or Elle's explanation of an inconclusive history. Exit 137 alone cannot distinguish a memory kill from a timeout. |

3. For a history finding, locate the zero-based indices in `history.edn`.
   Compare the `invoke` plan with the outcome. A `fail` includes only reads
   that returned and appends for which the client attempted a put.
   Use `placement.txt` to identify partitions and primary nodes. The
   `errors` field groups exceptions by cause chain and phase (`@op` or
   `@commit`). For unclassified client exceptions, `warnings.txt` includes
   the count and first stack trace for each group.
4. [Rerun the checker](#rerunning-the-checker-on-a-kept-history) to examine
   a saved history without repeating the load. A history write error invalidates
   findings based on that history.

#### History Metrics

Ducktests reports `historyStatistics` by default. [Workload characteristics](#workload-characteristics)
describe the transactions, their outcomes and the values they read.
[Workload coverage](#workload-coverage) shows which combinations of operations
occurred in the same transaction or in overlapping transactions.

Each group includes the counts behind its ratios. A ratio of `0.6` means 60%.
A zero denominator gives `null`, so you can distinguish a measured zero from
a missing sample.

##### Workload Characteristics

The following example uses two timed transactions and a load window from 0 to
30 ms. Both keys start empty. Key `x` is in a partition whose primary is node
N1, and key `y` is in a different partition whose primary is N2.

```text
0 ms     A starts
         read x [] -> append a to x
         read x [a]
         read y [] -> append b to y
10 ms    A commits

15 ms    B starts
         read x [a]
         read y [b]
25 ms    B commits
```

The table shows the timed phase with **B starting at 15 ms**.

| Field | Value | What it counts |
|---|---|---|
| `starts` | 2 | A starts at 0 ms and B at 15 ms. Each invocation adds one. |
| `outcomes` | `{"ok": 2}` | A commits at 10 ms and B at 25 ms. Each commit adds one to `ok`. |
| `commits` | 2 | Both transactions commit. Each `ok` adds one. |
| `writeTransactions` | 1 | A plans two appends, so it counts once as a writer. B plans only reads. |
| `transactionsWithRepeatedKeys` | 1 | A chooses `x` twice, so it counts once. B chooses each key once. |
| `firstWriteAttempts` | 2 | A plans the first append to each of two distinct keys. Each key counts once, even if the put never runs. |
| `firstWriteCommits` | 2 | A commits an append to each key. Later commits to the same keys would leave the count at two. |
| `committedReads` | 5 | A reads three times and B reads twice. Only reads in committed transactions count. |
| `readsAfterCommit` | 2 | Both keys have a committed append when B starts. |
| `nonemptyReads` | 3 | A reads `[a]` once. B reads `[a]` and `[b]`. Each nonempty read in a committed transaction adds one. |
| `maxListLength` | 1 | The longest list returned by any read in either committed transaction contains one token. |
| `readsWithEarlierCommittedAppend` | 2 | Both of B's reads contain a token that A committed before B started. Each read counts once. A's read of its own append contributes zero. |
| `multiPartitionCommits` | 2 | A and B each access two partitions and commit. B's reads alone qualify it. |
| `multiPrimaryCommits` | 2 | Both commits access keys owned by two primary nodes, N1 and N2. Each commit adds one. |
| `multiWritePrimaryCommits` | 1 | Only A writes to keys with different primaries. Its two writes count as one commit. Backup owners do not count. |
| `longestWithoutCommitMs` | 15 | The gaps are 10 ms before A commits, 15 ms between commits, and 5 ms after B commits. The middle gap is longest. |
| `maxInFlight` | 1 | A finishes before B starts, so at most one transaction is active at a time. |
| `sameKeyOverlapPairs` | 0 | A and B share both keys, but their transactions never overlap in journal order. |
| `successfulSameKeyOverlapPairs` | 0 | This counts pairs from `sameKeyOverlapPairs` where both transactions commit. There are no such pairs here. |

Now move B's start to **5 ms**. B waits for A to commit, reads the same
values, and commits at 25 ms. From 5 to 10 ms both transactions are active,
so `maxInFlight` rises to two. A and B share two keys but form just one pair.
`sameKeyOverlapPairs` rises to one. Since both transactions commit,
`successfulSameKeyOverlapPairs` also rises to one. Two readers, two writers,
or a reader and a writer can all form a pair.

In this version, `readsWithEarlierCommittedAppend` drops to zero. A's commit
appears in the journal after B's invocation, even though B receives both
values after A commits.

The following groups are directly under `historyStatistics`. The `finalReads`
group covers the [separate read phase](#did-the-final-reads-cover-every-key).

| Group | Question | What to compare |
|---|---|---|
| `progress` | How many starts ended in a commit? | `commitRatio` = commits / starts. Check `longestWithoutCommitMs` for pauses. |
| `transactionMix` | How often did plans include writes or revisit a key? | `writerRatio` = writeTransactions / starts. `repeatedKeyRatio` = transactionsWithRepeatedKeys / starts. |
| `readContent` | How often did committed reads return data? | `nonemptyReadRatio` = nonemptyReads / committedReads. This includes reads of a transaction's own writes. |
| `earlierCommitVisibility` | When a prior commit existed, how often did a read return a token from one? | `earlierCommitVisibilityRatio` = readsWithEarlierCommittedAppend / readsAfterCommit. |
| `writeCoverage` | How many keys with a planned append received a committed append? | `writtenKeyRatio` = firstWriteCommits / firstWriteAttempts. |
| `concurrency` | How often did both transactions in a same-key overlap commit? | `successfulOverlapRatio` = successfulSameKeyOverlapPairs / sameKeyOverlapPairs. |
| `placement` | How often did committed transactions span primary nodes? | `multiPrimaryRatio` = multiPrimaryCommits / commits. Compare `multiWritePrimaryCommits` for writes alone. |
| `finalReads` | How many touched keys did the final reads cover? | `finalReadRatio` = finalReadKeys / touchedKeys. Check `missingFinalReads` and `finalReadOutcomes` for failures and retries. |

In the original example, three of five reads return data, so `nonemptyReadRatio`
is 0.6. Both reads with an earlier commit return its token, so
`earlierCommitVisibilityRatio` is 1. When B starts at 5 ms, the first ratio
stays at 0.6 and the second becomes `null`. Neither key had a recorded commit
when B started.

##### Workload Coverage

Open `historyStatistics.workloadCoverage`. These groups describe observations
in the timed phase. For each nonzero count, `examples` shows
up to two relevant keys and the transactions' outcomes. The `invoke` and
`outcome` numbers are zero-based event indices in `history.edn`. Set
`retain_history` to inspect the full lists after a passing run.

Two transactions overlap if the journal records both invocations before
either outcome. A worker can wait for a lock during this interval. The
journal gives the order of transaction events, so the exact timing of
individual cache calls is unknown.

Use the example above with **B starting at 5 ms**. The counts below cover
committed transactions and pairs of overlapping commits, except for the
counts in `aborts`. A transaction or pair can contribute to several counts.

| Field | Value | What it counts |
|---|---|---|
| `readOnly` | 1 | A transaction only reads. |
| `multiKeyReaders` | 1 | A read-only transaction reads at least two distinct keys. |
| `repeatedReaders` | 0 | A read-only transaction reads a key more than once. |
| `multiKeyWriters` | 1 | A transaction appends to at least two distinct keys. |
| `readOwnWrites` | 1 | A transaction reads a key after appending to it, possibly with other operations in between. |
| `multipleAppends` | 0 | A transaction appends to a key more than once. |
| `writerPairs` | 0 | Both transactions append to a common key. These pairs can expose lost updates. |
| `multiKeyWriterPairs` | 0 | Both append to at least two shared keys. Compare the order of their tokens across the lists. |
| `pairReads` | 1 | A read-only transaction reads at least two keys written by an overlapping transaction. Both commit. |
| `multiPrimaryPairReads` | 1 | The shared write keys have at least two primary owners. |
| `allVisible` | 1 | The reader sees the writer's last token on every shared write key. |
| `noneVisible` | 0 | The reader sees none of those tokens. |
| `someVisible` | 0 | The reader sees some but not all of those tokens. Inspect these pairs for read skew. |
| `repeatReadPairs` | 0 | A read-only transaction reads the same key twice or more while an overlapping transaction writes it. |
| `intermediateReadPairs` | 0 | One transaction appends twice or more to a key. Its peer reads that key without writing it. |
| `crossReadPairs` | 0 | The transactions write disjoint keys and each reads a key the other writes. Inspect these pairs for write skew. |
| `rollbacks` | 0 | The client explicitly rolled back the transaction successfully. |
| `failedWriters` | 0 | A transaction ended in `fail` after attempting at least one put. This includes deliberate rollbacks. |
| `abortedWriteReadPairs` | 0 | A failed writer overlaps a committed transaction that reads one of the attempted write keys without writing it. |

Use these groups to see which patterns the workload exercised.

| Group | Question | What to compare |
|---|---|---|
| `readers` | How often did a read-only transaction read several keys? | `multiKeyReaderRatio` = multiKeyReaders / readOnly. Check `repeatedReaders` for repeated reads of a single key. |
| `writers` | Did writers spread appends across keys or revisit a key? | Compare `multiKeyWriters`, `readOwnWrites` and `multipleAppends`. One transaction can contribute to all three. |
| `competingWrites` | How often did competing writers share several write keys? | `multiKeyWriterPairRatio` = multiKeyWriterPairs / writerPairs. |
| `visibility` | Which writes did readers see, and how often did the keys span primary nodes? | `allVisible` + `noneVisible` + `someVisible` = `pairReads`. `multiPrimaryPairRatio` = multiPrimaryPairReads / pairReads. |
| `otherOverlaps` | How did reads overlap writes? | Use `repeatReadPairs` for repeated reads, `intermediateReadPairs` for multiple appends and `crossReadPairs` for potential write skew. |
| `aborts` | Did readers overlap failed writes? | Compare `failedWriters` with `abortedWriteReadPairs`. One failed writer can overlap several readers. `rollbacks` also includes read-only transactions. |

**Visibility across two keys.** A appends `a` to `x` and `b` to `y`.
B reads both keys and commits. The pair counts once in `pairReads` and once
in `multiPrimaryPairReads` because the keys have different primary owners.
For each shared write key, the test looks for A's last token in the first
list B read from that key.

B sees both tokens, so the pair contributes to `allVisible`. Seeing only
one would count as `someVisible`, and seeing neither would count as
`noneVisible`. If B starts at 15 ms instead, the two transactions no longer
overlap. The pair then contributes zero to `pairReads` and all three visibility counts.

**Tuning the next run.** For more writes across primary nodes, increase the
load time or budget. Key placement depends on cluster affinity.
For more competing writers, try `hot_keys` or reduce `keys`.
If most transactions access only one key, raise
`max_tx_length`. For more read-only transactions, lower `write_percent`.
To test opposite lock orders, enable `random_order` and watch for deadlocks
and timeouts. To observe reads around aborted writes, try `rollback_percent`
of 5. Check `outcomes` after each change. A run with few commits may give
Elle too little evidence to reach a verdict.

Zero means that the sample contained no qualifying observations. The counts
help tune the workload. Elle decides whether the observed values violate the
model. Check the client service's logs for `history.edn`, key placement
(`placement.txt`), and the checker output (`checker-serializable.txt`,
`checker-strict.txt`, and the files under `elle/`).

#### Framework Diagnostics

Set `diagnostics=true` to collect the following groups under the top-level
`diagnostics` field. By default the client skips queue measurements and the
history analyzer skips generator and pacing statistics.

| Group | Question | What to compare |
|---|---|---|
| `generator` | What plans did the generator produce? | Compare `choicesPerTransaction` with `max_tx_length`. `appendRatio` = commands.append / commands.r. Each selection plans one read, even if execution stops early. |
| `startGapNs` | How far apart were consecutive starts? | Compare the minimum (`min`) and 95th percentile (`p95`) in nanoseconds with the requested rate in `FixedRps` mode. Fewer than two starts give an empty object. |
| `recorder` | Did workers wait for the history writer? | `meanWaitNs` = historyQueueWaitNanos / historyQueueWaits. With no waits the mean is `null`. |

For the original A and B example, `choicesPerTransaction` is `{"2": 1, "3": 1}`.
The workers plan five reads and two appends, so `appendRatio` is 0.4. There
is only one start gap. Both `min` and `p95` are 15,000,000 ns.

For client profiling, set `jfr_enabled` alongside the `consistency` key.
Ducktests collects the client recording from its `jfr` directory.

##### Did the recorder keep up?

The history recorder queues each transaction's invocation and outcome,
including the values returned by reads. A dedicated thread writes these
events to `history.edn` during both the timed load and final reads.

If a worker waits 3 ms for queue space, `historyQueueWaits` increases by one
and `historyQueueWaitNanos` by 3,000,000. Wait times add up across workers.
Frequent waits can slow the load. In `FixedRps` mode, lower `tx_per_sec` to
give the writer time to catch up.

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

### Further Reading

- Jepsen's guide to histories, operation intervals, and consistency guarantees.
  [Consistency Models](https://jepsen.io/consistency/models)
- How read, write, and real-time dependencies relate transactions in a history.
  [Jepsen's guide to dependencies](https://jepsen.io/consistency/dependencies)
- Kyle Kingsbury and Peter Alvaro. 2021. *Elle: Inferring Isolation Anomalies
  from Experimental Observations*. Proceedings of the VLDB Endowment 14(3),
  268–280. [DOI 10.14778/3430915.3430918](https://doi.org/10.14778/3430915.3430918)
- Atul Adya, Barbara Liskov, and Patrick E. O'Neil. 2000.
  *Generalized Isolation Level Definitions*. In Proceedings of the 16th
  International Conference on Data Engineering (ICDE), 67–78. IEEE.
  [DOI 10.1109/ICDE.2000.839388](https://doi.org/10.1109/ICDE.2000.839388)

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
