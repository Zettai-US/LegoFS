#!/usr/bin/env python3
"""Assign one namespace lane per MPI rank before loading the interceptor."""
import json
import os
from pathlib import Path
import sys


def rank_command(config, environment):
    size = len(config["clients"])
    rank = int(environment["OMPI_COMM_WORLD_RANK"]) if size > 1 else 0
    if not 0 <= rank < size or (size > 1 and int(environment["OMPI_COMM_WORLD_SIZE"]) != size):
        raise ValueError("MPI membership does not match configured namespace lanes")
    path = config["io500"]
    if not isinstance(path, str) or '\0' in path or Path(path).name in ('', '.', '..'):
        raise ValueError("benchmark executable must have a nonempty file name")
    executable = Path(path)
    # numactl runs without the preload. Only the final benchmark process loads
    # it, so MPI launchers and binding helpers never consume client lanes.
    # Rust's exact executable scope runs after its dependency's constructor.
    # Keep shell/sync helpers out of that earlier scanning/patching pass too.
    # The library matches AT_EXECFN's basename, which is the invoked name even
    # for a symlink; Rust compares the canonical executable path separately.
    return ["numactl", "--membind=" + config["memory_node"],
               "--physcpubind=" + config["cpus"][rank], "env",
               "LD_PRELOAD=" + config["preload"],
               "LEGOFS_NAMESPACE_CLIENT_CONFIG=" + config["clients"][rank],
               "LEGOFS_NAMESPACE_ROOT=/legofs-namespace",
               "LEGOFS_INTERCEPT_EXECUTABLE=" + str(executable.resolve()),
               "INTERCEPT_HOOK_CMDLINE_FILTER=" + executable.name,
               "LEGOFS_OBSERVATION_MODE=off", config["io500"], config["ini"], "--mode=extended"]


def main():
    config = json.loads(Path(sys.argv[1]).read_text())
    command = rank_command(config, os.environ)
    os.execvp(command[0], command)


if __name__ == "__main__":
    main()
