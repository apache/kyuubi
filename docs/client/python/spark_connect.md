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

# Spark Connect

Kyuubi can serve [Spark Connect](https://spark.apache.org/docs/latest/spark-connect-overview.html) clients,
such as PySpark with `SparkSession.builder.remote(...)`. The Kyuubi server is the only endpoint
the client talks to: it authenticates the user, picks or launches the Spark engine of that user
and proxies the calls to it. This is experimental.

## Requirements

- The Spark Connect frontend is enabled with `kyuubi.frontend.protocols=GRPC`.
- The engine share level is `USER` or `CONNECTION`, the others are rejected at startup.
- The `spark-connect` jar matching the Spark distribution is on the classpath of the engine. Spark 4.0 and later
  ship it, for Spark 3.5 add `spark-connect_<scala version>-<spark version>.jar` to `$SPARK_HOME/jars`.
- The high availability discovery, ZooKeeper or Etcd, keeps the tokens of the engines, see
  [Engine token](#engine-token). Authenticating ZooKeeper is recommended, but not required.

## Server configuration

```properties
kyuubi.frontend.protocols=GRPC
kyuubi.frontend.grpc.bind.host=0.0.0.0
kyuubi.frontend.grpc.bind.port=10999

# TLS, both or none
kyuubi.frontend.grpc.ssl.cert.chain.path=/path/to/cert.pem
kyuubi.frontend.grpc.ssl.private.key.path=/path/to/key.pem

# Passwords are checked with the authentication provider, e.g. LDAP, JDBC or CUSTOM
kyuubi.authentication=LDAP

# Identity of the servers in ZooKeeper, which keeps the tokens of the engines
kyuubi.ha.zookeeper.auth.type=KERBEROS
```

## Connecting

The credentials travel in the connection string, the `=` of a Base64 value has to be percent-encoded:

```python
import base64, urllib.parse
from pyspark.sql import SparkSession

basic = "Basic " + base64.b64encode(b"alice:secret").decode()
url = "sc://kyuubi-host:10999/;use_ssl=true;user_id=alice;authorization=" + urllib.parse.quote(basic, safe="")
spark = SparkSession.builder.remote(url).getOrCreate()
spark.range(10).count()
```

When authentication is enabled the user comes from the credentials. A `user_id` that differs from it is rejected.
Without authentication the `user_id` of the request is trusted. With authentication but without TLS the server
logs a warning that the credentials travel in clear text.

## Settings of the admin

The sessions are set up as the ones of the other frontends are:

- the defaults of a user, `___user___.key=value`, and the overlay of the `kyuubi.session.conf.advisor` plugins
  are applied, as well as `kyuubi.engine.doAs.enabled` and `kyuubi.session.group.provider`;
- the limits `kyuubi.server.limit.connections.*` apply to the sessions, one session per `session_id` of a client.
  They count the sessions of this frontend, not the ones of the Thrift and REST frontends of the same server.

## Metrics

When the metrics are enabled, the gRPC frontend reports `kyuubi.grpc.connection.opened` (the connections open now),
`kyuubi.grpc.connection.total` and `kyuubi.grpc.connection.failed` (the sessions that were refused by a limit or whose
engine could not be reached, also per user as `kyuubi.grpc.connection.failed.<user>`). The engines are reported
with the metrics of the engines of the other frontends.

## Engine token

Every engine listens for Spark Connect on its own port. The server launches it with a random token,
`spark.connect.authenticate.token`, and presents it on each call it proxies, so the engine can not be
used by going around the server. A session can not set it. The credentials the client gave to Kyuubi are not
passed on to the engine.

A token is generated for every launch of an engine. The engine publishes it itself, in an ephemeral ZooKeeper
node next to its engine space, `<namespace>_token/<user>/<subdomain>/<engine ref id>` instead of
`<namespace>/<user>/<subdomain>`, before it registers. The node is gone with the engine however it ends, even
when the server that launched it is stopped. The subdomain of a Spark Connect engine is `grpc` unless the session
sets one, so it is not the engine of the SQL sessions of the same user, which the Thrift and REST frontends of
the same server start. For the `CONNECTION` level the subdomain part is the id of the session.
The Kyuubi servers of a high availability setup read the node when they did not launch the engine. The servers
tell the engine, when they launch it, whose identity may read the node (`spark.kyuubi.grpc.token.readers`): the
digest of `kyuubi.ha.zookeeper.auth.digest` for `DIGEST`, never the password, and the principal of
`kyuubi.ha.zookeeper.auth.principal` for `KERBEROS`. The nodes of the discovery are readable by anyone, this one
is not. Hence:

- With `kyuubi.ha.zookeeper.auth.type=DIGEST` the `kyuubi.ha.zookeeper.auth.digest` is required, or the server
  does not start.
- Etcd can not restrict a key to the servers. The token is kept in a plain key, readable by every client that
  reaches the cluster, and the server starts with a warning. Restrict the access to Etcd itself to keep the
  tokens from the engines.
- With `kyuubi.ha.zookeeper.auth.type=NONE`, the default, the servers have no identity to restrict the node to.
  The server starts, with a warning, and the node is as open as the rest of that ZooKeeper: anyone who can reach
  it can read the token of an engine. Set the type to `KERBEROS` or `DIGEST` to keep the tokens from them.
- With `DIGEST` the engines that the Thrift and REST frontends of the same server start get the digest too,
  they need it to register. Their users can read the tokens of the Spark Connect engines, so do not enable
  those frontends next to this one when the users are not to be trusted with each other's engines.
- The engines must not run as the identity of the servers, otherwise they can read the tokens of the other
  engines. With `KERBEROS`, give the engines their own principal with
  `kyuubi.ha.zookeeper.engine.auth.principal` and `kyuubi.ha.zookeeper.engine.auth.keytab`, which fall back to
  the ones of the servers when not set. With `DIGEST` the server does not pass its credentials to the engines.
  Do not put them in a `kyuubi-defaults.conf` that is readable by the engines either.
- With `KERBEROS` the servers of a deployment have to share the principal, as the node names one.

## Spark versions

| Spark | Engine startup | Token check of the engine port |
|-------|----------------|--------------------------------|
| 4.0 and later | yes | yes |
| 3.5 | yes, with the `spark-connect` jar added | no |

Spark 3.5 ignores the token, so the port of an engine on it serves whoever can reach it, not only Kyuubi.
The server logs a warning for such an engine and adds the same text to the warnings of the configuration calls
of the client, which PySpark shows as a `UserWarning`. Allow only the Kyuubi servers to reach the engine hosts there.

## Engine lifecycle

An engine stops after `kyuubi.session.engine.idle.timeout` without work. A Spark Connect operation, even one
that runs no Spark job such as a query of local data, and a Spark job both count as work while they run.
Open Spark Connect sessions that run nothing do not keep it alive. When the engine is gone, the first call of
a client that comes back fails with `UNAVAILABLE` and the next one gets a new engine and a new session. An
engine of the `CONNECTION` level is not stopped for having had no Spark job since it started, as the SQL
engine is.

## Session lifecycle

A Spark Connect client does not have to tell the server that it is done, PySpark closes its channel and
nothing else. A session is closed, which ends the engine of the `CONNECTION` level,
when the client sends `ReleaseSession`, or when every connection the session was used over is closed and
the session has not been called for 5 minutes. A client that comes back within that time, over a new
connection, keeps its session. With `kyuubi.session.close.on.disconnect=false` only the first applies, and
a session that is not released is closed by `kyuubi.session.idle.timeout`, which is 6 hours by default.
