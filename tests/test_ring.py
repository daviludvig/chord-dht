import importlib.util
import os
import socket
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from chord.core.constants import DEFAULT_HOST, DEFAULT_PORT

ROOT = Path(__file__).resolve().parent.parent
RING = ROOT / "scripts" / "ring.py"
N = 3

PORTS = range(DEFAULT_PORT, DEFAULT_PORT + N)

_spec = importlib.util.spec_from_file_location("ring_launcher", RING)
launcher = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(launcher)


def port_in_use(port: int) -> bool:
    with socket.socket() as sock:
        return sock.connect_ex((DEFAULT_HOST, port)) == 0


@unittest.skipIf(any(port_in_use(p) for p in PORTS), "ports of the test ring are in use")
class RingLauncher(unittest.TestCase):
    """The launcher against the stub node, in a scratch run directory."""

    def setUp(self):
        self.run_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.run_dir.cleanup)
        self.env = dict(os.environ, RING_NODE_MODULE="tests.stub_node",
                        RING_RUN_DIR=self.run_dir.name)
        self.addCleanup(self.ring, "down")

    def ring(self, *args):
        return subprocess.run([sys.executable, str(RING), *args], cwd=ROOT, env=self.env,
                              capture_output=True, text=True, timeout=60)

    def status_rows(self):
        lines = self.ring("status").stdout.splitlines()[1:]
        return {int(line.split()[0]): line.split() for line in lines}

    def test_up_kill_status_down(self):
        self.assertEqual(self.ring("up", str(N)).returncode, 0)
        rows = self.status_rows()
        self.assertEqual({p: rows[p][4] for p in PORTS},
                         {7400: "250", 7401: "178", 7402: "1"})

        self.assertEqual(self.ring("kill", "7401").returncode, 0)
        rows = self.status_rows()
        self.assertEqual(rows[7401][2:], ["dead", "-", "-"])
        self.assertEqual(rows[7400][2], "alive")
        self.assertEqual(rows[7402][2], "alive")

        again = self.ring("up", str(N))
        self.assertEqual(again.returncode, 1)
        self.assertIn("already up", again.stderr)

        self.assertEqual(self.ring("start", "7401").returncode, 0)
        self.assertEqual(self.status_rows()[7401][4], "178")

        pids = [int(row[1]) for row in self.status_rows().values()]
        self.assertEqual(self.ring("down").returncode, 0)
        self.assertFalse(any(port_in_use(p) for p in PORTS))
        self.assertFalse((Path(self.run_dir.name) / "ring.json").exists())
        self.assertTrue((Path(self.run_dir.name) / "logs" / "node-7400.log").exists())
        self.assertFalse(any(launcher.pid_alive(pid) for pid in pids))


if __name__ == "__main__":
    unittest.main()