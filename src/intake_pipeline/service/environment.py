"""Thin Docker/Compose wrapper for lifecycle and explicit worker termination."""

import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]


def docker(*arguments: str, capture=False, retry_read=False):
    executable = shutil.which("docker")
    desktop = Path("/Applications/Docker.app/Contents/Resources/bin/docker")
    if executable is None and desktop.is_file():
        executable = str(desktop)
    if executable is None:
        raise ValueError("Docker is not installed or cannot be found; install Docker with Compose")
    for attempt in range(3 if retry_read else 1):
        result = subprocess.run(
            [executable, *arguments],
            env={
                **os.environ,
                "PATH": str(Path(executable).parent) + os.pathsep + os.environ.get("PATH", ""),
            },
            check=False,
            text=True,
            stdout=subprocess.PIPE if capture else sys.stderr,
            stderr=subprocess.PIPE if retry_read else None,
        )
        if result.returncode == 0:
            return result.stdout
        # Only retry reads on this specific transport failure; never repeat a mutation.
        disconnected = "Cannot connect to the Docker daemon" in (result.stderr or "")
        if not retry_read or not disconnected or attempt == 2:
            if result.stderr:
                print(result.stderr, file=sys.stderr, end="")
            result.check_returncode()
        print(
            f"Docker status read disconnected; retry {attempt + 1}/2: {result.stderr.strip()}",
            file=sys.stderr,
        )
        time.sleep(0.25 * (attempt + 1))



def compose(*arguments: str, capture=False, retry_read=False):
    return docker(
        "compose", "-f", str(ROOT / "src/environment/compose.yaml"), *arguments, capture=capture,
        retry_read=retry_read,
    )


def setup():
    """Only setup downloads packages/images; up and reset use local images."""
    compose("pull", "postgres")
    compose("build")
    return {"status": "ready"}


def up(workers: int):
    compose(
        "up",
        "--detach",
        "--no-build",
        "--pull",
        "never",
        "--wait",
        "--wait-timeout",
        "120",
        "--scale",
        f"worker={workers}",
    )
    return {"status": "up", "workers": workers}


def down():
    # The assignment defines reset as down + up, so down removes durable test data.
    compose("down", "--volumes", "--remove-orphans")
    return {"status": "down"}


def workers():
    """Return stable container identities, not positions in a changing live list."""
    ids = compose("ps", "--all", "--quiet", "worker", capture=True, retry_read=True).split()
    if not ids:
        return []
    containers = json.loads(docker("inspect", *ids, capture=True, retry_read=True))
    return sorted(
        [
            {
                "index": int(c["Config"]["Labels"]["com.docker.compose.container-number"]),
                "container_id": c["Id"],
                "hostname": c["Config"]["Hostname"],
                "running": c["State"]["Running"],
                "exit_code": c["State"]["ExitCode"],
                "restart_count": c["RestartCount"],
                "restart_policy": c["HostConfig"]["RestartPolicy"]["Name"],
            }
            for c in containers
        ],
        key=lambda c: c["index"],
    )


def kill_worker(index: int | None = None):
    """SIGKILL exactly one live worker. Compose indices are one-based."""
    candidates = [w for w in workers() if w["running"] and (index is None or w["index"] == index)]
    if not candidates:
        raise ValueError("No live worker matches the requested index")
    target = candidates[0]
    docker("kill", "--signal", "SIGKILL", target["container_id"], capture=True)
    return {**target, "signal": "SIGKILL"}
