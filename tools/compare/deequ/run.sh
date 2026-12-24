#!/bin/sh
# Starts the Deequ adapter: Spark in one process, on all processors it is given.
set -eu
memory="$(sed -n 's/.*"memory_mib":\([0-9]*\).*/\1/p' "$1")"
# Two thirds of the limit for the heap; the rest is for what Java and Spark keep outside of it.
heap="${DEEQU_HEAP_MIB:-$((memory * 2 / 3))}"
opens=""
# What Spark needs opened on Java 17 (org.apache.spark.launcher.JavaModuleOptions).
for package in lang lang.invoke lang.reflect io net nio util util.concurrent \
    util.concurrent.atomic; do
    opens="$opens --add-opens=java.base/java.$package=ALL-UNNAMED"
done
for package in sun.nio.ch sun.nio.cs sun.security.action sun.util.calendar; do
    opens="$opens --add-opens=java.base/$package=ALL-UNNAMED"
done
# shellcheck disable=SC2086 # one word per option
exec /opt/java/openjdk/bin/java -Xmx"${heap}m" $opens \
    -Djdk.reflect.useDirectMethodHandle=false -Dio.netty.tryReflectionSetAccessible=true \
    -cp "/opt/deequ/classes:/opt/deequ/jars/*:/opt/spark/jars/*" dqstream.compare.Adapter "$1"
