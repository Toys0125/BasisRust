"""In-process counter and cancellation checks with no external workloads."""

import os
import platform
import signal
import unittest
from unittest.mock import Mock, patch

from harness import process


class ProcessTests(unittest.TestCase):
    def test_native_counters_are_usable_for_the_current_process(self):
        sampler = process.native_sampler()
        current = sampler(os.getpid())
        self.assertGreaterEqual(current["cpu_seconds"], 0)
        self.assertGreater(current["rss_bytes"], 0)
        if platform.system() == "Darwin":
            return
        counters = process.sample_process(os.getpid())
        self.assertAlmostEqual(counters["cpu_seconds"],
                               counters["kernel_cpu_seconds"] + counters["user_cpu_seconds"])
        self.assertGreater(counters["working_set_bytes"], 0)
        if os.name == "nt":
            self.assertGreater(process.windows_busy_seconds(), 0)
        else:
            self.assertGreaterEqual(counters["commit_charge_bytes"], counters["working_set_bytes"])

    def test_exit_between_poll_and_signal_is_a_clean_stop(self):
        child = Mock(pid=1234)
        child.poll.side_effect = [None, 0]
        child.send_signal.side_effect = ProcessLookupError()
        with patch.object(process.os, "killpg", create=True, side_effect=ProcessLookupError()):
            process.ProcessTree.stop(child)
        child.kill.assert_not_called()

    def test_embedded_callers_leave_signals_to_the_main_thread(self):
        with patch.object(process.threading, "current_thread", return_value=object()), \
                patch.object(process.signal, "signal") as register:
            with process.interruptible():
                pass
        register.assert_not_called()

    def test_termination_unwinds_once_then_restores_the_callers_handlers(self):
        numbers = [signal.SIGINT, signal.SIGTERM]
        if os.name == "nt":
            numbers.append(signal.SIGBREAK)
        before = {number: signal.getsignal(number) for number in numbers}
        with self.assertRaises(KeyboardInterrupt):
            with process.interruptible():
                try:
                    signal.getsignal(signal.SIGTERM)(signal.SIGTERM, None)
                finally:
                    for number in numbers:
                        self.assertEqual(signal.getsignal(number), signal.SIG_IGN)
        self.assertEqual({number: signal.getsignal(number) for number in numbers}, before)


if __name__ == "__main__":
    unittest.main()
