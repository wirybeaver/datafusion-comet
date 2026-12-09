#!/usr/bin/env bash
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

set -euo pipefail

profile=release
case "${1:-}" in
  --debug) profile=debug; shift ;;
esac
if [[ $# != 0 ]]; then echo "Usage: $0 [--debug]" >&2; exit 2; fi

bundle=$(cd "$(dirname "$0")" && pwd)
repo=$(git -C "$bundle" rev-parse --show-toplevel)
source "$bundle/versions.env"
out="$bundle/target"
bundle_id=$(git -C "$repo" rev-parse --short=12 HEAD:contrib/lance)
if [[ -n $(git -C "$repo" status --porcelain -- contrib/lance) ]]; then bundle_id+=-dirty; fi
mkdir -p "$out"
# Keep both the native binary and its build cache separate from stock Comet.
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$out/cargo}"
mkdir -p "$CARGO_TARGET_DIR"
CARGO_TARGET_DIR=$(cd "$CARGO_TARGET_DIR" && pwd)
stage=$(mktemp -d "$out/build.XXXXXX")
trap 'rm -rf "$stage"' EXIT

git clone -q --shared --no-checkout -- "$repo" "$stage/comet"
cd "$stage/comet"
tag="refs/tags/$COMET_RELEASE"
if ! git show-ref --verify --quiet "$tag"; then
  git fetch --no-tags https://github.com/apache/datafusion-comet.git "$tag:$tag"
fi
if [[ $(git rev-parse "$tag^{commit}") != "$COMET_REV" ]]; then
  echo "Comet tag $COMET_RELEASE does not resolve to pinned commit $COMET_REV" >&2
  exit 1
fi
git checkout -q --detach "$COMET_REV"
shopt -s nullglob
for patch in "$bundle"/patches/*.patch; do
  git apply "$patch"
done
cp "$bundle/pom.xml" contrib/lance/
cp -R "$bundle/spark" contrib/lance/spark
cp -R "$bundle/reader/." contrib/lance/native/
cp "$bundle/Cargo.lock" native/Cargo.lock

args=(build --locked -p datafusion-comet --features contrib-lance)
if [[ $profile == release ]]; then args+=(--release); fi
(cd native && cargo "${args[@]}")

jni="$CARGO_TARGET_DIR/$profile"
case "$(uname -s)" in
  Darwin) lib=libcomet.dylib ;;
  Linux) lib=libcomet.so ;;
  *) echo "Unsupported native bundle platform: $(uname -s)" >&2; exit 1 ;;
esac
./mvnw -B -f contrib/lance/pom.xml package -Pspark-4.1 -Drevision="$BUNDLE_VERSION" \
  '-Dcomet.arrow.relocation.exclude=org/apache/arrow/**' -Djni.dir="$jni" -Dmaven.test.skip=true
jar="contrib/lance/spark/target/comet-lance-spark4.1_2.13-$BUNDLE_VERSION.jar"
entry=$(unzip -Z1 "$jar" | awk -v lib="$lib" '$0 ~ "^org/apache/comet/[^/]+/[^/]+/" lib "$" {print}')
unzip -p "$jar" "$entry" | cmp - "$jni/$lib"
artifact="$out/comet-lance-spark4.1_2.13-$BUNDLE_VERSION-comet-$COMET_RELEASE-$bundle_id-$(uname -s)-$(uname -m)-$profile.jar"
mv "$jar" "$artifact"
echo "Built $artifact"
