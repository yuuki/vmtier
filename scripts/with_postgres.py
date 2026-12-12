#!/usr/bin/env python3
"""Run a command with a disposable PostgreSQL database.

The life-cycle tests of the archiver lease run on a PostgreSQL catalog and
read VMTIER_TEST_POSTGRES_DSN. When the variable is set, the command runs as
it is. When it is not, this script starts a temporary server, sets the
variable for the command, and removes the server afterwards:

  1. with the `initdb` and `pg_ctl` of a local PostgreSQL installation (on
     PATH or under /usr/lib/postgresql), in a temporary directory, listening
     on a free loopback port with a random password; as root, the server
     runs as the user `postgres`, because PostgreSQL refuses to run as root;
  2. otherwise in a container, when `docker` is there.

Without either the script fails: a check that needs the database must not
pass because the database is missing. The server is removed also when the
script gets SIGTERM or SIGHUP (a cancelled CI job).

Usage: with_postgres.py -- command [argument ...]
"""

from __future__ import annotations

import glob
import os
import pathlib
import pwd
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time

VARIABLE = "VMTIER_TEST_POSTGRES_DSN"
IMAGE = "postgres:17"


class SetupError(Exception):
    pass


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def local_binaries() -> pathlib.Path | None:
    """The directory of initdb and pg_ctl, the newest installed version."""
    found = shutil.which("initdb")
    if found and shutil.which("pg_ctl"):
        return pathlib.Path(found).parent
    versions = sorted(glob.glob("/usr/lib/postgresql/*/bin/initdb"), key=lambda p: int(p.split("/")[4]) if p.split("/")[4].isdigit() else 0)
    return pathlib.Path(versions[-1]).parent if versions else None


def as_postgres(cmd: list[str]) -> list[str]:
    """PostgreSQL refuses to run as root: run the command as `postgres`."""
    if os.geteuid() != 0:
        return cmd
    if shutil.which("runuser") is None:
        raise SetupError("running as root, and there is no runuser to start PostgreSQL as the user postgres")
    return ["runuser", "-u", "postgres", "--", *cmd]


def start_local(binaries: pathlib.Path) -> tuple[str, callable]:
    parent = None
    if os.geteuid() == 0:
        # A directory that the user postgres can reach.
        try:
            parent = pwd.getpwnam("postgres").pw_dir
        except KeyError as err:
            raise SetupError("running as root, and there is no user postgres") from err
    work = pathlib.Path(tempfile.mkdtemp(prefix="vmtier-postgres-", dir=parent))
    if os.geteuid() == 0:
        shutil.chown(work, "postgres")
    port = free_port()
    data, log, pwfile = work / "data", work / "server.log", work / "password"
    # A password, not trust: the port is open to every user of the machine,
    # and the role is a superuser.
    password = secrets.token_hex(16)
    pwfile.write_text(password + "\n")
    pwfile.chmod(0o600)
    if os.geteuid() == 0:
        shutil.chown(pwfile, "postgres")
    env = dict(os.environ, PGPASSWORD=password)

    def stop() -> None:
        subprocess.run(as_postgres([str(binaries / "pg_ctl"), "-D", str(data), "-m", "immediate", "-w", "stop"]), capture_output=True)
        shutil.rmtree(work, ignore_errors=True)

    try:
        for cmd in (
            [str(binaries / "initdb"), "-D", str(data), "-U", "vmtier", "--auth=scram-sha-256", f"--pwfile={pwfile}", "-E", "UTF8"],
            [str(binaries / "pg_ctl"), "-D", str(data), "-l", str(log), "-w", "-o",
             f"-p {port} -k {work} -c listen_addresses=127.0.0.1 -c fsync=off", "start"],
            [str(binaries / "createdb"), "-h", "127.0.0.1", "-p", str(port), "-U", "vmtier", "vmtier_test"],
        ):
            proc = subprocess.run(as_postgres(cmd), capture_output=True, text=True, env=env)
            if proc.returncode != 0:
                detail = log.read_text()[-2000:] if log.exists() else ""
                raise SetupError(f"{pathlib.Path(cmd[0]).name} failed:\n{proc.stdout}{proc.stderr}{detail}")
    except BaseException:
        stop()
        raise
    return f"postgres://vmtier:{password}@127.0.0.1:{port}/vmtier_test?sslmode=disable", stop


def start_container() -> tuple[str, callable]:
    port = free_port()
    password = secrets.token_hex(16)
    proc = subprocess.run(["docker", "run", "-d", "--rm", "-p", f"127.0.0.1:{port}:5432", "-e", "POSTGRES_USER=vmtier",
                           "-e", "POSTGRES_PASSWORD", "-e", "POSTGRES_DB=vmtier_test", IMAGE],
                          capture_output=True, text=True, env=dict(os.environ, POSTGRES_PASSWORD=password))
    if proc.returncode != 0:
        raise SetupError(f"docker run {IMAGE} failed:\n{proc.stderr}")
    container = proc.stdout.strip()

    def stop() -> None:
        subprocess.run(["docker", "rm", "-f", container], capture_output=True)

    # The server restarts once while the image initializes its database.
    deadline = time.monotonic() + 120
    ready = 0
    try:
        while time.monotonic() < deadline and ready < 3:
            probe = subprocess.run(["docker", "exec", container, "pg_isready", "-U", "vmtier", "-d", "vmtier_test", "-h", "127.0.0.1"], capture_output=True)
            ready = ready + 1 if probe.returncode == 0 else 0
            time.sleep(1)
    except BaseException:
        stop()
        raise
    if ready < 3:
        stop()
        raise SetupError(f"PostgreSQL in the container {IMAGE} did not become ready")
    return f"postgres://vmtier:{password}@127.0.0.1:{port}/vmtier_test?sslmode=disable", stop


def start() -> tuple[str, callable]:
    binaries = local_binaries()
    if binaries is not None:
        return start_local(binaries)
    if shutil.which("docker") is not None:
        return start_container()
    raise SetupError(f"no PostgreSQL for the tests of the archiver lease: set {VARIABLE} to a disposable database, "
                     "or install PostgreSQL (initdb, pg_ctl) or docker")


def main(argv: list[str]) -> int:
    if len(argv) < 2 or argv[0] != "--":
        print(__doc__, file=sys.stderr)
        return 2
    command = argv[1:]
    if os.environ.get(VARIABLE):
        return subprocess.run(command).returncode

    # A termination must remove the server too: raise, so that the cleanup
    # below runs. subprocess.run kills the command when it is left this way.
    def terminate(number, _frame):
        raise SystemExit(128 + number)

    for number in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(number, terminate)
    try:
        dsn, stop = start()
    except SetupError as err:
        print(err, file=sys.stderr)
        return 1
    try:
        return subprocess.run(command, env=dict(os.environ, **{VARIABLE: dsn})).returncode
    finally:
        stop()


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
