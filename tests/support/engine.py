"""Managed engine for integration tests."""

import hashlib
import os
import socket
import subprocess
import time
import urllib.error
import urllib.request
import uuid

_REPO_DIR = os.path.join(os.path.dirname(__file__), "..", "..")
_ENGINE_DIR = os.path.join(_REPO_DIR, "engine")


def _find_free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _wait_for_ready(port, token=None, timeout=15):
    """Wait until the engine is accepting HTTP requests.

    When the engine has ``COFLUX_REQUIRE_AUTH=true``, the discover endpoint
    returns 401 without a token.  We accept any non-connection-error response
    (including 401) as proof the engine is up, but if *token* is supplied we
    send it so we get a clean 200.
    """
    url = f"http://127.0.0.1:{port}/api/discover"
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            headers = {"Host": f"healthcheck.localhost:{port}"}
            if token:
                headers["Authorization"] = f"Bearer {token}"
            req = urllib.request.Request(url, headers=headers)
            urllib.request.urlopen(req, timeout=1)
            return
        except urllib.error.HTTPError:
            # Any HTTP response (including 401/403) means the engine is up.
            return
        except (urllib.error.URLError, OSError):
            time.sleep(0.1)
    raise TimeoutError(f"engine not ready on port {port} within {timeout}s")


SUPER_TOKEN = "test-super-token"


class ManagedEngine:
    """Start/stop a Coflux engine for tests.

    Runs the engine from source (``npm --prefix engine install`` first),
    or via Docker when COFLUX_IMAGE is set.
    Auth is disabled so tests don't need tokens for normal operations.
    A super token is configured for management endpoints (rotate, etc.).

    Pass ``extra_env`` to override or extend the default environment
    variables (e.g. to enable authentication).
    """

    def __init__(self, data_dir, port=None, extra_env=None):
        self.port = port or _find_free_port()
        self.data_dir = data_dir
        self._proc = None
        self._container = None
        self._image = os.environ.get("COFLUX_IMAGE")
        self._extra_env = extra_env or {}

    def start(self, timeout=30):
        if self._image:
            self._start_docker(self._image, timeout)
        else:
            self._start_local(timeout)

    def _start_local(self, timeout):
        cli_path = os.path.abspath(os.environ.get("COFLUX_BIN", "coflux"))
        env = {
            "PATH": os.environ["PATH"],
            "HOME": os.environ.get("HOME", "/tmp"),
            "PORT": str(self.port),
            "COFLUX_DATA_DIR": self.data_dir,
            "COFLUX_PUBLIC_HOST": "%.localhost:" + str(self.port),
            "COFLUX_REQUIRE_AUTH": "false",
            # kubernetes is allowed so that its configuration can be
            # exercised; storing a pool config contacts no cluster. ecs
            # and lambda are exercised against stand-ins for their APIs
            # (support.ecs, support.lambda_fake).
            "COFLUX_LAUNCHER_TYPES": "process,docker,kubernetes,ecs,lambda",
            "COFLUX_SUPER_TOKEN_HASH": hashlib.sha256(SUPER_TOKEN.encode()).hexdigest(),
            # Signs service tokens and encrypts secrets.
            "COFLUX_SECRET": "test-secret",
            "COFLUX_CLI_PATH": cli_path,
            **self._extra_env,
        }
        # COFLUX_ENGINE_COMMAND runs the suite against another build or host of
        # the engine, from the repository root. COFLUX_SERVER_COMMAND is its
        # old name, still read for now.
        command = os.environ.get("COFLUX_ENGINE_COMMAND") or os.environ.get(
            "COFLUX_SERVER_COMMAND"
        )
        self._proc = subprocess.Popen(
            command.split() if command else ["node", "--import", "tsx", "node/src/main.ts"],
            cwd=_REPO_DIR if command else _ENGINE_DIR,
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        _wait_for_ready(self.port, timeout=timeout)

    def _start_docker(self, image, timeout):
        self._container = f"coflux-test-{uuid.uuid4().hex[:8]}"
        subprocess.run(
            [
                "docker",
                "run",
                "-d",
                "--name",
                self._container,
                "-p",
                f"{self.port}:7777",
                "-v",
                f"{self.data_dir}:/data",
                "-e",
                "COFLUX_PUBLIC_HOST=%.localhost:7777",
                "-e",
                "COFLUX_REQUIRE_AUTH=false",
                "-e",
                f"COFLUX_SUPER_TOKEN_HASH={hashlib.sha256(SUPER_TOKEN.encode()).hexdigest()}",
                "-e",
                "COFLUX_SECRET=test-secret",
                image,
            ],
            check=True,
            stdout=subprocess.DEVNULL,
        )
        _wait_for_ready(self.port, timeout=timeout)

    def stop(self):
        if self._container:
            subprocess.run(
                ["docker", "rm", "-f", self._container],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                check=False,
            )
            self._container = None
        elif self._proc:
            self._proc.terminate()
            try:
                self._proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self._proc.kill()
                self._proc.wait()
            self._proc = None

    def restart(self, timeout=30):
        self.stop()
        self.start(timeout=timeout)
