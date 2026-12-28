"""Own the processes created by a run and sample their native CPU and memory counters."""

import contextlib
import os
import pathlib
import platform
import re
import signal
import subprocess
import threading

WINDOWS = os.name == "nt"
CLOCK_TICKS = os.sysconf("SC_CLK_TCK") if hasattr(os, "sysconf") else 100


if WINDOWS:
    import ctypes

    class FILETIME(ctypes.Structure):
        _fields_ = [("low", ctypes.c_uint32), ("high", ctypes.c_uint32)]

    class PROCESS_MEMORY_COUNTERS(ctypes.Structure):
        _fields_ = [
            ("cb", ctypes.c_uint32), ("PageFaultCount", ctypes.c_uint32),
            ("PeakWorkingSetSize", ctypes.c_size_t), ("WorkingSetSize", ctypes.c_size_t),
            ("QuotaPeakPagedPoolUsage", ctypes.c_size_t), ("QuotaPagedPoolUsage", ctypes.c_size_t),
            ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t), ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
            ("PagefileUsage", ctypes.c_size_t), ("PeakPagefileUsage", ctypes.c_size_t),
        ]

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    psapi = ctypes.WinDLL("psapi", use_last_error=True)
    kernel32.OpenProcess.restype = ctypes.c_void_p
    kernel32.OpenProcess.argtypes = [ctypes.c_uint32, ctypes.c_int, ctypes.c_uint32]
    kernel32.GetProcessTimes.argtypes = [ctypes.c_void_p, ctypes.POINTER(FILETIME), ctypes.POINTER(FILETIME), ctypes.POINTER(FILETIME), ctypes.POINTER(FILETIME)]
    kernel32.GetSystemTimes.argtypes = [ctypes.POINTER(FILETIME)] * 3
    kernel32.CloseHandle.argtypes = [ctypes.c_void_p]
    psapi.GetProcessMemoryInfo.argtypes = [ctypes.c_void_p, ctypes.POINTER(PROCESS_MEMORY_COUNTERS), ctypes.c_uint32]


def filetime_seconds(value):
    return ((value.high << 32) | value.low) / 10_000_000


def windows_busy_seconds():
    """Cumulative non-idle CPU time across the host, in the same units as process samples."""
    if not WINDOWS:
        raise RuntimeError("GetSystemTimes requires Windows")
    idle, kernel, user = FILETIME(), FILETIME(), FILETIME()
    if not kernel32.GetSystemTimes(ctypes.byref(idle), ctypes.byref(kernel), ctypes.byref(user)):
        raise ctypes.WinError(ctypes.get_last_error())
    return filetime_seconds(kernel) + filetime_seconds(user) - filetime_seconds(idle)


def sample_process(pid):
    """CPU and memory counters for a child process.

    Windows uses GetProcessTimes/GetProcessMemoryInfo. Linux reads /proc, where
    utime/stime come from field 14/15 of /proc/<pid>/stat (in clock ticks) and
    resident memory from VmRSS in /proc/<pid>/status. Linux has no direct
    equivalent of the Windows commit charge, so resident plus swapped pages is
    reported instead; that makes *_commit_charge_bytes a different quantity
    here and not comparable to a Windows run.
    """
    if platform.system() == "Darwin":
        # The detailed Windows/Linux capture schema requires separate user
        # and kernel time. Portable experiments use macos_metrics instead.
        raise ValueError("Use run-avatar-workload.py for macOS counters")
    if WINDOWS:
        handle = kernel32.OpenProcess(0x1000, False, pid)
        if not handle:
            return None
        try:
            created, exited, kernel, user = FILETIME(), FILETIME(), FILETIME(), FILETIME()
            counters = PROCESS_MEMORY_COUNTERS()
            counters.cb = ctypes.sizeof(counters)
            if not kernel32.GetProcessTimes(handle, ctypes.byref(created), ctypes.byref(exited), ctypes.byref(kernel), ctypes.byref(user)):
                return None
            if not psapi.GetProcessMemoryInfo(handle, ctypes.byref(counters), counters.cb):
                return None
            return {
                "kernel_cpu_seconds": filetime_seconds(kernel),
                "user_cpu_seconds": filetime_seconds(user),
                "cpu_seconds": filetime_seconds(kernel) + filetime_seconds(user),
                "working_set_bytes": counters.WorkingSetSize,
                "commit_charge_bytes": counters.PagefileUsage,
            }
        finally:
            kernel32.CloseHandle(handle)

    try:
        counters = linux_process_times(pid)
        with open(f"/proc/{pid}/status", "rb") as stream:
            status = stream.read().decode("ascii", "replace")
    except (OSError, ValueError, IndexError):
        return None
    pages = {}
    for line in status.splitlines():
        key, _, value = line.partition(":")
        if key in ("VmRSS", "VmSwap"):
            pages[key] = int(value.split()[0]) * 1024
    working_set = pages.get("VmRSS", 0)
    return {
        "kernel_cpu_seconds": counters["kernel_cpu_seconds"],
        "user_cpu_seconds": counters["user_cpu_seconds"],
        "cpu_seconds": counters["user_cpu_seconds"] + counters["kernel_cpu_seconds"],
        "working_set_bytes": working_set,
        "commit_charge_bytes": working_set + pages.get("VmSwap", 0),
    }


def _linux_stat(pid):
    # comm can contain spaces, non-UTF-8 bytes and parentheses.
    return pathlib.Path(f"/proc/{pid}/stat").read_bytes().rpartition(b")")[2].split()


def linux_process_times(pid):
    stat = _linux_stat(pid)
    return {"user_cpu_seconds": int(stat[11]) / CLOCK_TICKS,
            "kernel_cpu_seconds": int(stat[12]) / CLOCK_TICKS,
            "rss_bytes": int(stat[21]) * os.sysconf("SC_PAGE_SIZE")}


def linux_metrics(pid):
    counters = linux_process_times(pid)
    return {"cpu_seconds": counters["user_cpu_seconds"] + counters["kernel_cpu_seconds"],
            "rss_bytes": counters["rss_bytes"]}


def macos_metrics(pid):
    # BSD ps reports cumulative process CPU time and resident memory in KiB.
    values = subprocess.check_output(['/bin/ps', '-p', str(pid), '-o', 'time=', '-o', 'rss='], text=True).split()
    if len(values) != 2:
        raise RuntimeError(f'Cannot sample macOS process {pid}')
    clock, rss = values
    days = 0
    if '-' in clock:
        day, clock = clock.split('-', 1)
        days = int(day)
    parts = clock.split(':')
    if len(parts) not in (2, 3):
        raise ValueError('Invalid macOS process CPU time')
    seconds = float(parts[-1]) + int(parts[-2]) * 60
    if len(parts) == 3:
        seconds += int(parts[0]) * 3600
    seconds += days * 86400
    resident = int(rss) * 1024
    if seconds < 0 or resident < 0:
        raise ValueError('Invalid macOS process counters')
    return {'cpu_seconds': seconds, 'rss_bytes': resident}


def native_sampler():
    if platform.system() == 'Darwin':
        return macos_metrics
    if os.name != 'nt':
        return linux_metrics

    def sample(pid):
        counters = sample_process(pid)
        if counters is None:
            raise RuntimeError(f'Cannot sample Windows process {pid}')
        return {'cpu_seconds': counters['cpu_seconds'], 'rss_bytes': counters['working_set_bytes']}
    return sample


class ProcessTree:
    """Own POSIX sessions or one private Windows kill-on-close Job Object."""
    def __init__(self):
        self.processes = []
        self.job = None
        if os.name == 'nt':
            from .windows_job import WindowsProcessJob
            self.job = WindowsProcessJob()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    @staticmethod
    def command(command, cpus):
        return ['taskset', '-c', cpus, *command] if cpus and os.name != 'nt' else command

    def start(self, command, cpus=None, **kwargs):
        command = self.command(command, cpus)
        if self.job:
            process = self.job.start(command, affinity_mask=sum(1 << n for n in cpu_list(cpus)) if cpus else None,
                                     creationflags=subprocess.CREATE_NEW_PROCESS_GROUP, **kwargs)
        else:
            process = subprocess.Popen(command, start_new_session=True, **kwargs)
        self.processes.append(process)
        return process

    @staticmethod
    def stop(process, timeout=15):
        if process.poll() is not None:
            return
        try:
            if os.name == 'nt':
                process.send_signal(signal.CTRL_BREAK_EVENT)
            else:
                os.killpg(process.pid, signal.SIGINT)
        except OSError:
            # The child can exit between poll() and delivery of the signal.
            if process.poll() is not None:
                return
            raise
        try:
            process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            # The run will be invalidated if graceful shutdown did not succeed.
            process.kill()
            process.wait(timeout=5)

    def close(self):
        try:
            for process in reversed(self.processes):
                try:
                    self.stop(process)
                except (OSError, subprocess.TimeoutExpired):
                    pass
        finally:
            if self.job:
                self.job.close()
            else:
                # Include descendants remaining after the direct parent exited.
                for process in self.processes:
                    try:
                        os.killpg(process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
            for process in self.processes:
                process.wait(timeout=5)
                if process.stdin:
                    process.stdin.close()
            self.processes.clear()


def cpu_list(text):
    values = set()
    for group in text.split(','):
        if not re.fullmatch(r'\d+(?:-\d+)?', group):
            raise ValueError('CPU lists must be comma-separated IDs/ranges, e.g. 0-3,6')
        ends = [int(n) for n in group.split('-')]
        a, b = ends[0], ends[-1]
        if b < a or b >= (os.cpu_count() or 1):
            raise ValueError('CPU list outside the logical processor range')
        values.update(range(a, b + 1))
    if os.name == 'nt' and (os.cpu_count() or 1) > 64:
        raise ValueError('Windows affinity supports a single processor group (<=64 CPUs)')
    if hasattr(os, 'sched_getaffinity') and not values <= os.sched_getaffinity(0):
        raise ValueError('CPU list contains processors outside this process\'s allowed affinity')
    return sorted(values)


def require_running(server, client=None):
    for label, process in (("server", server), ("client", client)):
        if process is not None and process.poll() is not None:
            raise RuntimeError(f"{label} exited unexpectedly: {process.returncode}")


@contextlib.contextmanager
def interruptible():
    """Let termination unwind the owner's cleanup, then restore the caller's handlers."""
    if threading.current_thread() is not threading.main_thread():
        # Only the main interpreter thread may register process-wide handlers.
        yield
        return
    handlers = {}

    def interrupt(*_):
        for signum in handlers:
            signal.signal(signum, signal.SIG_IGN)
        raise KeyboardInterrupt

    try:
        for signum in (signal.SIGINT, signal.SIGTERM, *([signal.SIGBREAK] if WINDOWS else [])):
            handlers[signum] = signal.signal(signum, interrupt)
        yield
    finally:
        for signum, previous in handlers.items():
            signal.signal(signum, previous)
