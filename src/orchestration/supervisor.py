"""
SplitStream Background Services Supervisor.
Manages continuous background execution of:
1. Autonomous Gather Daemon (listening for 100% chunk completion events)
2. Predictive Remedial Provisioner (monitoring queue depth & auto-scaling)
"""

import threading
import time
import logging

from src.gather.daemon import start_daemon as run_gather_daemon
from src.orchestration.provisioner import RemedialProvisioner

logger = logging.getLogger("splitstream.supervisor")


class SystemSupervisor:
    """Manages background threads for autonomous platform daemons."""

    def __init__(self):
        self._gather_thread = None
        self._provisioner_thread = None
        self._stop_event = threading.Event()
        self._provisioner_instance = None
        self._is_running = False

    def _run_gather_loop(self):
        """Wrapper for gather daemon with automatic reconnect/restart."""
        print(" [SUPERVISOR] Autonomous Gather Daemon thread starting...", flush=True)
        while not self._stop_event.is_set():
            try:
                run_gather_daemon()
            except Exception as e:
                if self._stop_event.is_set():
                    break
                print(f" [SUPERVISOR] [!] Gather Daemon error: {e}. Reconnecting in 3s...", flush=True)
                time.sleep(3)

    def _run_provisioner_loop(self):
        """Wrapper for predictive autoscaler loop."""
        print(" [SUPERVISOR] Predictive Remedial Provisioner thread starting...", flush=True)
        self._provisioner_instance = RemedialProvisioner()
        while not self._stop_event.is_set():
            try:
                self._provisioner_instance.evaluate_and_scale()
            except Exception as e:
                print(f" [SUPERVISOR] [!] Provisioner tick error: {e}", flush=True)
            self._stop_event.wait(timeout=5)

    def start(self):
        """Starts all autonomous platform daemons in background threads."""
        if self._is_running:
            return

        self._stop_event.clear()

        self._gather_thread = threading.Thread(
            target=self._run_gather_loop,
            name="SplitStream-GatherDaemon",
            daemon=True,
        )
        self._gather_thread.start()

        self._provisioner_thread = threading.Thread(
            target=self._run_provisioner_loop,
            name="SplitStream-ProvisionerDaemon",
            daemon=True,
        )
        self._provisioner_thread.start()

        self._is_running = True
        print(" [SUPERVISOR] All platform background daemons successfully launched.", flush=True)

    def stop(self):
        """Stops background platform daemons."""
        if not self._is_running:
            return
        self._stop_event.set()
        self._is_running = False
        print(" [SUPERVISOR] Platform background daemons stopped.", flush=True)


_supervisor_singleton = None


def get_supervisor() -> SystemSupervisor:
    """Returns the global supervisor singleton."""
    global _supervisor_singleton
    if _supervisor_singleton is None:
        _supervisor_singleton = SystemSupervisor()
    return _supervisor_singleton
