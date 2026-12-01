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

# Installing and Configuring Kyuubi Spark AuthZ Plugin

## Pre-install

- [Apache Ranger](https://ranger.apache.org/)

  The plugin talks to a Ranger PDP (Policy Decision Point) server (default) or Ranger Admin
  server to do privilege check. A Ranger 2.9.0 server or above needs to be installed ahead
  and available to use.

- Building(optional)

  If your Ranger or Spark distribution is not compatible with the official pre-built [artifact](https://mvnrepository.com/artifact/org.apache.kyuubi/kyuubi-spark-authz) in maven central.
  You need to [build](build.md) the plugin targeting the spark/ranger you are using by yourself.

## Install

Use either the shaded jar `kyuubi-spark-authz-shaded_*.jar` or the `kyuubi-spark-authz_*.jar` with its transitive dependencies available for spark runtime classpath, such as
- Copied to `$SPARK_HOME/jars`, or
- Specified to `spark.jars` configuration

## Configure

### Authorizer Modes

The plugin supports two authorizer modes, selected by `ranger.authorizer.impl.class`:

- `org.apache.ranger.authz.remote.RangerRemoteAuthorizer` (default): Ranger PDP mode.
  Authorization requests are sent to the Ranger PDP server via REST APIs. The plugin is a thin
  client: policies are not downloaded to the client side, and access audits are recorded by
  the PDP server.
- `org.apache.ranger.authz.embedded.RangerEmbeddedAuthorizer`: embedded mode, working as the
  previous Ranger plugin did: policies are pulled from the Ranger admin server and access
  requests are evaluated locally on the Spark driver side.

:::{warning}
The plugin reads Ranger configuration from `ranger-spark-audit.xml`,
`ranger-spark-security.xml` and `ranger-spark-policymgr-ssl.xml`, then from the files of the
service, e.g. `ranger-spark-<service>-security.xml`; a file takes precedence over the ones
before it, except that the files of the service cannot change the service name. The files are looked up with the class loader of the plugin and then in the
working directory, so user jars (e.g. `spark.jars`) cannot provide them when the plugin is
installed in `$SPARK_HOME/jars`. Hadoop default resources (such as `core-site.xml`) are not
read, and JVM system properties are not read as settings, but they can fill `${...}`
references in the files, as in other Hadoop configuration files. Users who can change the
classpath or the JVM options of the engine process can still change the configuration, for
example through `spark.driver.extraClassPath`, `spark.driver.userClassPathFirst` or
`spark.driver.extraJavaOptions`, or through `spark.files` and `spark.yarn.dist.files` in
YARN cluster mode, where the working directory of the driver is on its classpath. Restrict
these Spark configurations, e.g. with `kyuubi.session.conf.restrict.list`. The plugin also
fails to initialize when the Ranger service name, or the Ranger PDP server address in Ranger
PDP mode, is missing.
:::

#### Ranger PDP mode (default)

- Create `ranger-spark-security.xml` in `$SPARK_CONF_DIR` (`$SPARK_HOME/conf` by default) and
  add the following configurations for pointing to the right Ranger PDP server.

```xml
<configuration>
    <property>
        <name>ranger.plugin.spark.service.name</name>
        <value>a ranger service name, e.g. a ranger hive service name</value>
    </property>

    <property>
        <name>ranger.authz.remote.pdp.url</name>
        <value>ranger pdp server address like https://ranger-pdp.org:8585</value>
    </property>

</configuration>
```

The Ranger PDP server rejects unauthenticated requests with `401`, so configure the PDP
client authentication with `ranger.authz.remote.authn.type` (`header`, `jwt` or
`kerberos`) and the matching `ranger.authz.remote.authn.*` properties. Encryption and
extra headers are configured with `ranger.authz.remote.ssl.*` and
`ranger.authz.remote.header.*` properties. Refer to the
[Ranger client libraries](https://cwiki.apache.org/confluence/display/RANGER/Ranger+Client+Libraries)
for the full list.

For example, header authentication sends the caller in the header that the Ranger PDP
server reads it from (`ranger.pdp.authn.header.username`, e.g. `X-Forwarded-User`). It
trusts the client, so prefer `kerberos` or `jwt` unless only trusted hosts can reach the
Ranger PDP server.

```xml
<property>
    <name>ranger.authz.remote.authn.type</name>
    <value>header</value>
</property>

<property>
    <name>ranger.authz.remote.authn.header.X-Forwarded-User</name>
    <value>the caller, e.g. spark</value>
</property>
```

Configure the Ranger PDP server in `ranger-pdp-site.xml` as well:

- `ranger.authz.service.<service>.servicetype=hive` must map the service to its service
  type. The plugin leaves the service type to the PDP server, which loads the service with
  the settings of that type, e.g. `ranger.authz.servicetype.hive.*`, and rejects requests
  for a service without a service type.
- `ranger.pdp.service.<service>.delegation.users` must list the authenticated caller
  (or callers) that the plugin uses. The plugin sends authorization requests on behalf
  of the session user, and the PDP rejects requests from a caller that is not listed
  with `403 <caller> is not authorized`.
- `ranger.authz.default.use.rangerGroups=true` and
  `ranger.authz.default.use.only.rangerGroups=true` if user groups are resolved from the
  Ranger UserStore. With only the former, the Ranger UserStore groups are added to the
  groups from the UGI instead of replacing them. In Ranger PDP mode, the plugin does not
  read these settings from `ranger-spark-security.xml`: the PDP server resolves the
  groups. Without them, the groups come from the UGI and group-scoped policies may
  silently stop matching.

#### Embedded mode

The shaded jar does not bundle the embedded authorizer. Add
`org.apache.ranger:authz-embedded` (version 2.9.0 or above, matching your Ranger
deployment) and its transitive Maven dependencies to the Spark classpath when using this
mode, except the ones Spark already provides, e.g. Hadoop, Jackson core and SLF4J, and the
logging backends, e.g. `reload4j`. Do not copy the jars of the Ranger PDP distribution as
they are: they conflict with the Spark jars, e.g. a `LinkageError` on `javax.ws.rs` classes.

Set the authorizer implementation to the embedded one in `ranger-spark-security.xml`:

```xml
<property>
    <name>ranger.authorizer.impl.class</name>
    <value>org.apache.ranger.authz.embedded.RangerEmbeddedAuthorizer</value>
</property>
```

### Settings for Connecting Ranger Admin

The Ranger Admin connection settings in this section apply to the embedded mode, where
the plugin pulls policies from the Ranger admin server and evaluates access requests
locally.

#### ranger-spark-security.xml

- Create `ranger-spark-security.xml` in `$SPARK_CONF_DIR` (`$SPARK_HOME/conf` by default) and
  add the following configurations for pointing to the right Ranger admin server. Ranger Admin
  rejects unauthenticated policy downloads by default
  (`ranger.admin.allow.unauthenticated.download.access`), so configure a user that the
  Ranger service allows to download policies (`policy.download.auth.users`), or Kerberos.

```xml
<configuration>
    <property>
        <name>ranger.plugin.spark.policy.rest.url</name>
        <value>ranger admin address like http://ranger-admin.org:6080</value>
    </property>

    <property>
        <name>ranger.plugin.spark.service.name</name>
        <value>a ranger hive service name</value>
    </property>

    <property>
        <name>ranger.plugin.spark.policy.cache.dir</name>
        <value>./a ranger hive service name/policycache</value>
    </property>

    <property>
        <name>ranger.plugin.spark.policy.pollIntervalMs</name>
        <value>5000</value>
    </property>

    <property>
        <name>ranger.plugin.spark.policy.source.impl</name>
        <value>org.apache.ranger.admin.client.RangerAdminRESTClient</value>
    </property>

    <property>
        <name>ranger.plugin.spark.policy.rest.client.username</name>
        <value>a user allowed to download the policies of the ranger service</value>
    </property>

    <property>
        <name>ranger.plugin.spark.policy.rest.client.password</name>
        <value>the password of the user</value>
    </property>

</configuration>
```

##### Using Macros in Row Level Filters

Macros are supported for using user/group/tag in row filter expressions in both Ranger PDP and embedded modes, introduced in [Ranger 2.3](https://cwiki.apache.org/confluence/display/RANGER/Apache+Ranger+2.3.0+-+Release+Notes). This feature helps significantly simplify row filter expressions by using user/group/tag's attributes instead of explicit conditions. Considering a user with an attribute `born_city` of value `Guangzhou`, the row filter condition as `city='${{USER.born_city}}'` will be transformed to `city='Guangzhou'` in execution plan. More supported macros and usage refer to [RANGER-3605](https://issues.apache.org/jira/browse/RANGER-3605) and [RANGER-3550](https://issues.apache.org/jira/browse/RANGER-3550).

- In Ranger PDP mode, enable the UserStore Enricher on the Ranger PDP server in `ranger-pdp-site.xml` by setting `ranger.authz.default.enable.implicit.userstore.enricher=true` (or `ranger.authz.service.<service>.enable.implicit.userstore.enricher=true` for a single service). Setting `ranger.plugin.spark.enable.implicit.userstore.enricher` in `ranger-spark-security.xml` has no effect in Ranger PDP mode.
- In embedded mode, add the following configs to `ranger-spark-security.xml` to enable the UserStore Enricher required by macros:

```xml
    <property>
        <name>ranger.plugin.spark.enable.implicit.userstore.enricher</name>
        <value>true</value>
        <description>Enable UserStoreEnricher for fetching user and group attributes if using macros or scripts in row-filters since Ranger 2.3</description>
    </property>

    <property>
        <name>ranger.plugin.hive.policy.cache.dir</name>
        <value>./a ranger hive service name/policycache</value>
        <description>As Authz plugin reuses hive service def, a policy cache path is required for caching UserStore and Tags for "hive" service def, while "ranger.plugin.spark.policy.cache.dir config" is the path for caching policies in service. </description>
    </property>    
```

##### Showing all disallowed privileges

This setting applies to both the Ranger PDP and embedded modes.

By default, Authz plugin checks required privileges one by one and throw the first unsatisfied privilege in exception. By setting `ranger.plugin.spark.authorize.in.single.call` to `true`, Authz plugin executes access checks in single call and throws all disallowed privileges in exception message. This setting also reduces the number of authorization requests in Ranger PDP mode.

```xml
<property>
    <name>ranger.plugin.spark.authorize.in.single.call</name>
    <value>true</value>
    <description>Enable access checks in single call with all disallowed privileges thrown in exception. Default value is false.</description>
</property>
```

#### ranger-spark-audit.xml

In the embedded mode, create `ranger-spark-audit.xml` in `$SPARK_CONF_DIR` and add the following
configurations to enable/disable auditing. In Ranger PDP mode, access audits are recorded by
the PDP server, and this file is not required.

```xml
<configuration>

    <property>
        <name>xasecure.audit.is.enabled</name>
        <value>true</value>
    </property>

    <property>
        <name>xasecure.audit.destination.db</name>
        <value>false</value>
    </property>

    <property>
        <name>xasecure.audit.destination.db.jdbc.driver</name>
        <value>com.mysql.jdbc.Driver</value>
    </property>

    <property>
        <name>xasecure.audit.destination.db.jdbc.url</name>
        <value>jdbc:mysql://10.171.161.78/ranger</value>
    </property>

    <property>
        <name>xasecure.audit.destination.db.password</name>
        <value>rangeradmin</value>
    </property>

    <property>
        <name>xasecure.audit.destination.db.user</name>
        <value>rangeradmin</value>
    </property>

</configuration>
```

### Settings for Spark Session Extensions

Add `org.apache.kyuubi.plugin.spark.authz.ranger.RangerSparkExtension` to the spark configuration `spark.sql.extensions`.

```properties
spark.sql.extensions=org.apache.kyuubi.plugin.spark.authz.ranger.RangerSparkExtension
```

