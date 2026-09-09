#!/usr/bin/env python3
"""Assign one namespace lane per MPI rank before loading the interceptor."""
import json
import os
from pathlib import Path
import sys


def main():
    config = json.loads(Path(sys.argv[1]).read_text())
    size = len(config["clients"])
    rank = int(os.environ["OMPI_COMM_WORLD_RANK"]) if size > 1 else 0
    if not 0 <= rank < size or (size > 1 and int(os.environ["OMPI_COMM_WORLD_SIZE"]) != size):
        raise ValueError("MPI membership does not match configured namespace lanes")
    # numactl runs without the preload. Only the final benchmark process loads
    # it, so MPI launchers and binding helpers never consume client lanes.
    command = ["numactl", "--membind=" + config["memory_node"],
               "--physcpubind=" + config["cpus"][rank], "env",
               "LD_PRELOAD=" + config["preload"],
               "BADFS_NAMESPACE_CLIENT_CONFIG=" + config["clients"][rank],
               "BADFS_NAMESPACE_ROOT=/legofs-namespace",
               "BADFS_INTERCEPT_EXECUTABLE=" + config["io500"],
               "BADFS_OBSERVATION_MODE=off", config["io500"], config["ini"], "--mode=extended"]
    os.execvp(command[0], command)


if __name__ == "__main__":
    main()
