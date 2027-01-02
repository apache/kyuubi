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

# Internal Secure Access

Kyuubi supports secure communication channels for all internal interactions, both:

* Between the Kyuubi server and Kyuubi engines.
* Between Kyuubi server instances (REST API high availability mode).

If `kyuubi.internal.security.enabled` is set to `true`, all internal communication are encrypted.
Currently, it's enforced to set `kyuubi.internal.security.enabled` to `true` if you want to use
REST API high availability mode.

## Managing encryption secrets

Encryption secrets are managed by a subclass of `org.apache.kyuubi.service.authentication.EngineSecuritySecretProvider`,
which can be configured via `kyuubi.internal.security.secret.provider`.

Kyuubi provides the following built-in implementations:

* simple: Use the pre-shared secret configured by `kyuubi.internal.security.secret.provider.simple.secret`.
* zookeeper: Use the secret stored in the ZooKeeper znode configured by `kyuubi.ha.zookeeper.engine.secure.secret.node`.

We strongly recommend restricting access to these secrets.

* If using the `simple` provider, you should also configure `kyuubi.server.redaction.regex`
  (e.g., `(?i)secret|password|token|access[.]?key`) to redact the secret.
* If using the `zookeeper` provider, ensure that ACLs (Access Control Lists) are properly configured for the znode
  where the secret is stored.

Custom implementations of `EngineSecuritySecretProvider` are also supported for advanced secret management needs.

## Configurations

The related configurations can be found at [Internal Configurations](../configuration/settings.md#internal).

