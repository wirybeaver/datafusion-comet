<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Lance scan bundle

Lance bundle 0.1.0 targets Apache Comet 1.2.0.

Build the Spark 4.1 bundle with `contrib/lance/build-bundle.sh` (JDK 17, Maven wrapper,
Rust, protoc and unzip). Pass `--debug` for a development build. The script checks out
the official release tag in `versions.env` in a temporary directory, verifies its commit, applies the bundle's
patches, then builds Comet and the separate driver module in one Maven reactor after compiling the native library. The output jar under
`contrib/lance/target/` contains the platform's `libcomet`.

The driver's sources, service registrations and provided Lance dependencies belong to
`contrib/lance/spark/pom.xml`. The bundle build passes
`-Dcomet.arrow.relocation.exclude=org/apache/arrow/**` when packaging Comet.
The small `patches/arrow-relocation-exclude.patch` supplies that property for Comet 1.2.0.
Remove the patch when the pinned release includes the property proposed in
[Comet #7901](https://github.com/apache/datafusion-comet/pull/7901).

Use this jar as the Comet plugin, alongside the released Lance Spark connector. Spark
discovers the bundled Lance provider through its service registration. The provider
reads the pinned snapshot and fragments from the connector's planned partitions.
The driver layer alone builds against the pinned Comet planner stub; native reads
require the reader layer in the stacked PR.

To reproduce a bundle, check out its release commit, which selects the driver sources,
patches and Comet pin together. A change to Comet main does not advance the pin.
The artifact name includes the bundle version, Comet release, bundle source tree ID, platform and build profile.
For a compatibility update, update the release tag and its expected commit in the bundle, refresh its patches and lockfile,
and verify the packaged reader before releasing the new combination. The standard native
workspace does not depend on the bundle reader.
