<!--
- Licensed to the Apache Software Foundation (ASF) under one or more
- contributor license agreements.  See the NOTICE file distributed with
- this work for additional information regarding copyright ownership.
- The ASF licenses this file to You under the Apache License, Version 2.0
- (the "License"); you may not use this file except in compliance with
- the License.  You may obtain a copy of the License at
-
-   http://www.apache.org/licenses/LICENSE-2.0
-
- Unless required by applicable law or agreed to in writing, software
- distributed under the License is distributed on an "AS IS" BASIS,
- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
- See the License for the specific language governing permissions and
- limitations under the License.
-->

# Metrics

Kyuubi has a configurable metrics system based on the [Dropwizard Metrics Library](https://metrics.dropwizard.io/).
This allows users to report Kyuubi metrics to a variety of `kyuubi.metrics.reporters`.
The metrics provide instrumentation for specific activities and Kyuubi server.

## Configurations

The metrics system is configured via `$KYUUBI_HOME/conf/kyuubi-defaults.conf`.

|               Key               |  Default   |                                                                                                                                                                                                                                               Meaning                                                                                                                                                                                                                                                |   Type   | Since |
|---------------------------------|------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|----------|-------|
| kyuubi.metrics.enabled          | `true`     | Set to true to enable kyuubi metrics system                                                                                                                                                                                                                                                                                                                                                                                                                                                          | boolean  | 1.2.0 |
| kyuubi.metrics.reporters        | `JSON`     | A comma-separated list for all metrics reporters<ul> <li>CONSOLE - ConsoleReporter which outputs measurements to CONSOLE periodically.</li> <li>JMX - JmxReporter which listens for new metrics and exposes them as MBeans.</li>  <li>JSON - JsonReporter which outputs measurements to json file periodically.</li> <li>PROMETHEUS - PrometheusReporter which exposes metrics in Prometheus format.</li> <li>SLF4J - Slf4jReporter which outputs measurements to system log periodically.</li></ul> | seq      | 1.2.0 |
| kyuubi.metrics.console.interval | `PT5S`     | How often should report metrics to console                                                                                                                                                                                                                                                                                                                                                                                                                                                           | duration | 1.2.0 |
| kyuubi.metrics.json.interval    | `PT5S`     | How often should report metrics to JSON file                                                                                                                                                                                                                                                                                                                                                                                                                                                         | duration | 1.2.0 |
| kyuubi.metrics.json.location    | `metrics`  | Where the JSON metrics file located                                                                                                                                                                                                                                                                                                                                                                                                                                                                  | string   | 1.2.0 |
| kyuubi.metrics.prometheus.path  | `/metrics` | URI context path of prometheus metrics HTTP server                                                                                                                                                                                                                                                                                                                                                                                                                                                   | string   | 1.2.0 |
| kyuubi.metrics.prometheus.port  | `10019`    | Prometheus metrics HTTP server port                                                                                                                                                                                                                                                                                                                                                                                                                                                                  | int      | 1.2.0 |
| kyuubi.metrics.slf4j.interval   | `PT5S`     | How often should report metrics to SLF4J logger                                                                                                                                                                                                                                                                                                                                                                                                                                                      | duration | 1.2.0 |

## Metrics

These metrics include:

|                 Metrics Prefix                 |             Metrics Suffix             |                                                                                                  Description                                                                                                  |   Type    | Since  |
|------------------------------------------------|----------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-----------|--------|
| kyuubi.exec.pool.threads.alive                 |                                        | Threads keepAlive in the backend executive thread pool                                                                                                                                                        | gauge     | 1.2.0  |
| kyuubi.exec.pool.threads.active                |                                        | Threads active in the backend executive thread pool                                                                                                                                                           | gauge     | 1.2.0  |
| kyuubi.exec.pool.work_queue.size               |                                        | Work queue size in the backend executive thread pool                                                                                                                                                          | gauge     | 1.7.0  |
| kyuubi.connection.total                        |                                        | Cumulative connection count                                                                                                                                                                                   | counter   | 1.2.0  |
| kyuubi.connection.total                        | `${sessionType}`                       | Cumulative connection count with session type `${sessionType}`                                                                                                                                                | counter   | 1.7.0  |
| kyuubi.connection.opened                       |                                        | Current active connection count                                                                                                                                                                               | gauge     | 1.2.0  |
| kyuubi.connection.opened                       | `${user}`                              | Current active connections count requested by a `${user}`                                                                                                                                                     | counter   | 1.2.0  |
| kyuubi.connection.opened                       | `${user}`</br>`${sessionType}`         | Current active connections count requested by a `${user}` with session type `${sessionType}`                                                                                                                  | counter   | 1.7.0  |
| kyuubi.connection.opened                       | `${sessionType}`                       | Current active connections count with session type `${sessionType}`                                                                                                                                           | counter   | 1.7.0  |
| kyuubi.connection.failed                       |                                        | Cumulative failed connection count                                                                                                                                                                            | counter   | 1.2.0  |
| kyuubi.connection.failed                       | `${user}`                              | Cumulative failed connections for a `${user}`                                                                                                                                                                 | counter   | 1.2.0  |
| kyuubi.connection.failed                       | `${sessionType}`                       | Cumulative failed connection count with session type `${sessionType}`                                                                                                                                         | counter   | 1.7.0  |
| kyuubi.operation.total                         |                                        | Cumulative opened operation count                                                                                                                                                                             | counter   | 1.5.0  |
| kyuubi.operation.total                         | `${operationType}`                     | Cumulative opened count for the operation `${operationType}`                                                                                                                                                  | counter   | 1.5.0  |
| kyuubi.operation.opened                        |                                        | Current opened operation count                                                                                                                                                                                | gauge     | 1.5.0  |
| kyuubi.operation.opened                        | `${operationType}`                     | Current opened count for the operation `${operationType}`                                                                                                                                                     | counter   | 1.5.0  |
| kyuubi.operation.failed                        | `${operationType}`<br/>`.${errorType}` | Cumulative failed count for the operation `${operationType}` with a particular `${errorType}`, e.g. `execute_statement.AnalysisException`                                                                     | counter   | 1.5.0  |
| kyuubi.operation.state                         | `${operationState}`                    | Kyuubi operation state rate                                                                                                                                                                                   | meter     | 1.5.0  |
| kyuubi.operation.exec_time                     | `${operationType}`                     | Execution time histogram for the operation `${operationType}`, now only `ExecuteStatement` is enabled.                                                                                                        | histogram | 1.7.0  |
| kyuubi.engine.total                            |                                        | Cumulative created engines                                                                                                                                                                                    | counter   | 1.2.0  |
| kyuubi.engine.startup.time                     |                                        | Startup time histogram for successfully created engines, from submitting a new engine to the engine being registered and discovered by Kyuubi server                                                          | histogram | 1.12.0 |
| kyuubi.engine.kubernetes.pod.discovery.latency |                                        | Time in milliseconds from Spark engine Pod creation to the informer ADD callback. Pods created before the event handler was created are excluded. UPDATE and DELETE events do not contribute samples.         | histogram | 1.13.0 |
| kyuubi.engine.timeout                          |                                        | Cumulative timeout engines                                                                                                                                                                                    | counter   | 1.2.0  |
| kyuubi.engine.failed                           | `${user}`                              | Cumulative explicitly failed engine count for a `${user}`                                                                                                                                                     | counter   | 1.2.0  |
| kyuubi.engine.failed                           | `${errorType}`                         | Cumulative explicitly failed engine count for a particular `${errorType}`, e.g. `ClassNotFoundException`                                                                                                      | counter   | 1.2.0  |
| kyuubi.engine.startup.permit.limit.total       |                                        | Concurrently startup engines permit limit                                                                                                                                                                     | meter     | 1.11.0 |
| kyuubi.engine.startup.permit.available         |                                        | Available permits of concurrently startup engines                                                                                                                                                             | gauge     | 1.11.0 |
| kyuubi.engine.startup.permit.waiting           |                                        | Startup engines that waiting to acquire permit                                                                                                                                                                | gauge     | 1.11.0 |
| kyuubi.backend_service.open_session            |                                        | Kyuubi backend service `openSession` method execution time and rate                                                                                                                                           | timer     | 1.5.0  |
| kyuubi.backend_service.close_session           |                                        | Kyuubi backend service `closeSession` method execution time and rate                                                                                                                                          | timer     | 1.5.0  |
| kyuubi.backend_service.get_info                |                                        | Kyuubi backend service `getInfo` method execution time and rate                                                                                                                                               | timer     | 1.5.0  |
| kyuubi.backend_service.execute_statement       |                                        | Kyuubi backend service `executeStatement` method execution time and rate                                                                                                                                      | timer     | 1.5.0  |
| kyuubi.backend_service.get_type_info           |                                        | Kyuubi backend service `getTypeInfo` method execution time and rate                                                                                                                                           | timer     | 1.5.0  |
| kyuubi.backend_service.get_catalogs            |                                        | Kyuubi backend service `getCatalogs` method execution time and rate                                                                                                                                           | timer     | 1.5.0  |
| kyuubi.backend_service.get_schemas             |                                        | Kyuubi backend service `getSchemas` method execution time and rate                                                                                                                                            | timer     | 1.5.0  |
| kyuubi.backend_service.get_tables              |                                        | Kyuubi backend service `getTables` method execution time and rate                                                                                                                                             | timer     | 1.5.0  |
| kyuubi.backend_service.get_table_types         |                                        | Kyuubi backend service `getTableTypes` method execution time and rate                                                                                                                                         | timer     | 1.5.0  |
| kyuubi.backend_service.get_columns             |                                        | Kyuubi backend service `getColumns` method execution time and rate                                                                                                                                            | timer     | 1.5.0  |
| kyuubi.backend_service.get_functions           |                                        | Kyuubi backend service `getFunctions` method execution time and rate                                                                                                                                          | timer     | 1.5.0  |
| kyuubi.backend_service.get_operation_status    |                                        | Kyuubi backend service `getOperationStatus` method execution time and rate                                                                                                                                    | timer     | 1.5.0  |
| kyuubi.backend_service.cancel_operation        |                                        | Kyuubi backend service `cancelOperation` method execution time and rate                                                                                                                                       | timer     | 1.5.0  |
| kyuubi.backend_service.close_operation         |                                        | Kyuubi backend service `closeOperation` method execution time and rate                                                                                                                                        | timer     | 1.5.0  |
| kyuubi.backend_service.get_result_set_metadata |                                        | Kyuubi backend service `getResultSetMetadata` method execution time and rate                                                                                                                                  | timer     | 1.5.0  |
| kyuubi.backend_service.fetch_results           |                                        | Kyuubi backend service `fetchResults` method execution time and rate                                                                                                                                          | timer     | 1.5.0  |
| kyuubi.backend_service.fetch_log_rows_rate     |                                        | Kyuubi backend service `fetchResults` method that fetch log rows rate                                                                                                                                         | meter     | 1.5.0  |
| kyuubi.backend_service.fetch_result_rows_rate  |                                        | Kyuubi backend service `fetchResults` method that fetch result rows rate                                                                                                                                      | meter     | 1.5.0  |
| kyuubi.backend_service.get_primary_keys        |                                        | Kyuubi backend service `get_primary_keys` method execution time and rate                                                                                                                                      | meter     | 1.6.0  |
| kyuubi.backend_service.get_cross_reference     |                                        | Kyuubi backend service `get_cross_reference` method execution time and rate                                                                                                                                   | meter     | 1.6.0  |
| kyuubi.operation.state                         | `${operationType}`<br/>`.${state}`     | The `${operationType}` with a particular `${state}` rate, e.g. `BatchJobSubmission.pending`, `BatchJobSubmission.finished`. Note that, the terminal states are cumulative, but the intermediate ones are not. | meter     | 1.6.0  |
| kyuubi.metadata.request.opened                 |                                        | Current opened count for the metadata requests                                                                                                                                                                | counter   | 1.6.1  |
| kyuubi.metadata.request.total                  |                                        | Metadata requests time and rate                                                                                                                                                                               | meter     | 1.6.0  |
| kyuubi.metadata.request.failed                 |                                        | Metadata requests failure time and rate                                                                                                                                                                       | meter     | 1.6.0  |
| kyuubi.metadata.request.retrying               |                                        | Retrying metadata requests time and rate, it is not cumulative                                                                                                                                                | meter     | 1.6.0  |
| kyuubi.operation.batch_pending_max_elapse      |                                        | The batch pending max elapsed time on current kyuubi instance                                                                                                                                                 | gauge     | 1.10.1 |

Before v1.5.0, if you use these metrics:
- `kyuubi.statement.total`
- `kyuubi.statement.opened`
- `kyuubi.statement.failed.${errorType}`

Since v1.5.0, you can use the following metrics to replace:
- `kyuubi.operation.total.ExecuteStatement`
- `kyuubi.operation.opened.ExecuteStatement`
- `kyuubi.operation.failed.ExecuteStatement.${errorType}`

## Grafana and Prometheus

[Grafana](https://grafana.com/) is a popular open and composable observability platform. Kyuubi provides
a Grafana Dashboard template at `<KYUUBI_HOME>/grafana/dashboard-template.json` to help users to monitor
the Kyuubi server.

To use the provided Grafana Dashboard, [Prometheus](https://prometheus.io/) must be used to collect Kyuubi
server's metrics.

By default, Kyuubi server exposes Prometheus metrics at `http://<host>:10019/metrics`, you can also modify
the relative configurations in `kyuubi-defaults.conf`.

```
kyuubi.metrics.enabled          true
kyuubi.metrics.reporters        PROMETHEUS
kyuubi.metrics.prometheus.port  10019
kyuubi.metrics.prometheus.path  /metrics
```

To verify Prometheus metrics endpoint, run `curl http://<host>:10019/metrics`, and the output should look like

```
# HELP kyuubi_buffer_pool_mapped_count Generated from Dropwizard metric import (metric=kyuubi.buffer_pool.mapped.count, type=com.codahale.metrics.jvm.JmxAttributeGauge)
# TYPE kyuubi_buffer_pool_mapped_count gauge
kyuubi_buffer_pool_mapped_count 0.0
# HELP kyuubi_memory_usage_pools_PS_Eden_Space_max Generated from Dropwizard metric import (metric=kyuubi.memory_usage.pools.PS-Eden-Space.max, type=com.codahale.metrics.jvm.MemoryUsageGaugeSet$$Lambda$231/207471778)
# TYPE kyuubi_memory_usage_pools_PS_Eden_Space_max gauge
kyuubi_memory_usage_pools_PS_Eden_Space_max 2.064646144E9
# HELP kyuubi_gc_PS_MarkSweep_time Generated from Dropwizard metric import (metric=kyuubi.gc.PS-MarkSweep.time, type=com.codahale.metrics.jvm.GarbageCollectorMetricSet$$Lambda$218/811207775)
# TYPE kyuubi_gc_PS_MarkSweep_time gauge
kyuubi_gc_PS_MarkSweep_time 831.0
...
```

Set Prometheus's scraper to target the Kyuubi server cluster endpoints, for example,

```
cat > /etc/prometheus/prometheus.yml <<EOF
global:
scrape_interval: 10s
scrape_configs:
  - job_name: "kyuubi-server"
    scheme: "http"
    metrics_path: "/metrics"
    static_configs:
      - targets:
          - "kyuubi-server-1:10019"
          - "kyuubi-server-2:10019"
EOF
```

Grafana has built-in support for Prometheus, add the Prometheus data source, and then import the
`<KYUUBI_HOME>/grafana/dashboard-template.json` into Grafana and customize.

If you have good ideas to improve the dashboard, please don't hesitate to reach out to us by opening
GitHub [Issues](https://github.com/apache/kyuubi/issues)/[PRs](https://github.com/apache/kyuubi/pulls)
or sending an email to `dev@kyuubi.apache.org`.
