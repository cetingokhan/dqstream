#!/bin/sh
# Entry point of the comparison container. Splits its processors between the driver and the tool
# that is measured, and prepares the control group the driver starts each tool in.
# Needs a writable cgroup v2 tree, hence a privileged container.
set -eu
root=/sys/fs/cgroup
# The root of the machine has no such file. Some runtimes show it to privileged containers;
# groups made there would not be inside the limits of this container.
if [ ! -f "$root/cgroup.type" ]; then
    echo "error: this container sees the control groups of the machine, not its own" >&2
    exit 1
fi
mkdir -p "$root/driver"
# A group with children may not hold processes itself.
for process in $(cat "$root/cgroup.procs"); do
    echo "$process" > "$root/driver/cgroup.procs" 2>/dev/null || true
done
echo "+cpuset +cpu +memory" > "$root/cgroup.subtree_control"
echo "$DRIVER_CPUS" > "$root/driver/cpuset.cpus"
exec "$@"
