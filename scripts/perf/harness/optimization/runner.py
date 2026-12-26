"""Run all frozen Linux optimization benchmark families, sequentially.

Build/freeze named executables in --binaries: server, registry, reliable,
transport (unit tests), protocol (unit tests), client-tests, core-gpu (GPU
unit tests). --client selects the SAME frozen workload client for controls
and candidates. Supply preencoded mono 48 kHz, 20 ms Opus clips with --audio.

micro: registry (3), fault transport (3), ignored micro/profilers (6).
live: 1,000/1,500 avatars; with audio, 250 clients/25 speakers and 100/100.
stress: 250 clients/250 speakers, retained separately from eligible trials.
profile: 1,500 avatars; 30 s, 199 Hz perf user-cycle/DWARF server+client.

No builds run here. Output must be new. Live windows are 20 s warmup/60 s
measurement, fixed ports 64142/64353, four client and 16 server/Rayon workers.
Counter scope for micro is whole process, including setup and the UDP driver.
Live summaries retain strict cumulative setup-retry checks; compare with
compare-optimization-suite.py for explicit measurement-window eligibility.
"""

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from ..io import FIXTURES, PERF, sha256, write_json
from ..process import ProcessTree, interruptible
from ..windows_summary import summarize


SERVER_CONFIG = FIXTURES / 'avatar-cpu-only-server.xml'
MICRO_BINARIES = ('registry', 'reliable', 'transport', 'protocol', 'client-tests', 'core-gpu')
TESTS = (
    ('transport', 'ordered_admission_microbench'),
    ('transport', 'peer_snapshot_microbench'),
    ('protocol', 'bench_word_channel_read_against_bit_loop_reference'),
    ('client-tests', 'profile_receive_framing'),
    ('client-tests', 'profile_750_clients_framing_cpu'),
    ('core-gpu', 'profile_gpu_distance_consumption'),
)
EVENTS = 'task-clock,cycles,instructions,cache-references,cache-misses,context-switches'


def parse_options(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('suite', choices=['micro', 'live', 'stress', 'profile'])
    parser.add_argument('--binaries', type=Path, required=True)
    parser.add_argument('--client', type=Path, required=True, help='common frozen workload client')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--audio', type=Path)
    args = parser.parse_args(argv)
    args.binaries = args.binaries.resolve()
    args.output = args.output.resolve()
    args.client = args.client.resolve()
    args.required = MICRO_BINARIES if args.suite == 'micro' else ('server',)
    missing = [name for name in args.required if not (args.binaries / name).is_file()]
    if missing:
        parser.error('missing frozen binaries: ' + ', '.join(missing))
    if not args.client.is_file():
        parser.error('frozen workload client is missing')
    if args.output.exists():
        parser.error(f'output already exists: {args.output}')
    if args.suite == 'stress' and not args.audio:
        parser.error('stress suite requires --audio')
    if args.suite in ('live', 'stress') and args.audio:
        args.audio = args.audio.resolve()
        if not args.audio.is_dir():
            parser.error('audio folder does not exist')
        if not any(path.is_file() for path in args.audio.glob('*.opus')):
            parser.error('audio folder contains no .opus files')
    else:
        # Micro and avatar-only profile commands never consume the corpus.
        args.audio = None
    return args


def micro_commands(binaries):
    for peers, batch in ((1, 1), (64, 1), (64, 64)):
        yield f'registry-{peers}-{batch}', [binaries / 'registry', '--config', SERVER_CONFIG,
                                            '--peers', peers, '--ops', 32768 // peers, '--batch', batch]
    for scenario in ('nofault', 'loss', 'reorder'):
        yield 'reliable-' + scenario, [binaries / 'reliable', '--scenario', scenario, '--messages', 512]
    for binary, test in TESTS:
        yield test, [binaries / binary, test, '--ignored', '--nocapture', '--test-threads=1']


def workload_command(args, capture, clients, speakers=0):
    cmd = [sys.executable, str(PERF / 'run-windows-avatar-workload.py'),
           '--server', str(args.binaries / 'server'), '--client', str(args.client),
           '--server-config', str(SERVER_CONFIG), '--clients', str(clients), '--workers', '4',
           '--rayon-threads', '16', '--warmup-seconds', '20', '--window-seconds', '60',
           '--no-server-avatar-diagnostics', '--port', '64142', '--health-port', '64353',
           '--output', str(capture)]
    if speakers:
        cmd.extend(['--voice-audio-folder', str(args.audio), '--voice-speaker-percent', str(speakers),
                    '--no-voice-reencode', '--no-client-shared-receive', '--client-voice-all-clients'])
    return cmd


def summarize_workload(capture, output, failures, *, profile=False):
    """Retain malformed and missing workload evidence alongside failed checks."""
    name = 'avatar-1500' if profile else capture.name
    label = 'profile' if profile else name
    case = 'profile-' + name if profile else name
    if not (capture / 'workload.json').is_file():
        failures.append(label + '-missing-workload')
        return False
    try:
        result = summarize(capture)
        write_json(output / f'{name}.summary.json', result)
    except (KeyError, ValueError, TypeError, IndexError, ArithmeticError, OSError) as error:
        failures.append(label + '-validation')
        (output / f'{name}-validation-error.txt').write_text(str(error) + '\n', encoding='utf-8')
        print(json.dumps({'case': case, 'valid': False, 'error': str(error)}), flush=True)
        return False
    if not result['valid']:
        failures.append(label + '-validation')
    print(json.dumps({'case': case, 'valid': result['valid'],
                      'failed': [k for k, passed in result['checks'].items() if not passed],
                      'metrics': result['metrics']}), flush=True)
    return True


class Suite:
    def __init__(self, args):
        self.args = args
        self.out = args.output
        self.failures = []
        self.env = dict(os.environ, RAYON_NUM_THREADS='16', TOKIO_WORKER_THREADS='16')
        for key in ('Password', 'BASIS_SERVER_PASSWORD', 'BASIS_AVATAR_DIAGNOSTICS', 'BASIS_VOICE_DIAGNOSTIC_CSV'):
            self.env.pop(key, None)

    def run(self, name, cmd, timeout=600):
        print(name, flush=True)
        write_json(self.out / f'{name}.command.json', cmd)
        status = {'exit_code': None, 'timed_out': False}
        with (self.out / f'{name}.log').open('w', encoding='utf-8') as log, ProcessTree() as owner:
            try:
                process = owner.start(cmd, env=self.env, stdout=log, stderr=subprocess.STDOUT)
                try:
                    process.wait(timeout=timeout)
                except subprocess.TimeoutExpired:
                    status['timed_out'] = True
                    owner.stop(process, timeout=30)
                status['exit_code'] = process.returncode
            except OSError as error:
                status['error'] = str(error)
                print(str(error), file=log)
            finally:
                write_json(self.out / f'{name}.status.json', status)
        if status['exit_code'] != 0 or status['timed_out']:
            self.failures.append(name)
            print(f"{name}: FAILED ({status['exit_code']})", flush=True)

    def micro(self):
        for name, command in micro_commands(self.args.binaries):
            self.run(name, ['perf', 'stat', '-x', ';', '-e', EVENTS,
                            '-o', str(self.out / f'{name}.perf.csv'), '--', *map(str, command)])

    def live(self):
        cases = [('avatar-1000', 1000, 0), ('avatar-1500', 1500, 0)]
        if self.args.audio:
            cases += [('voice-10pct', 250, 10), ('voice-100pct', 100, 100)]
        if self.args.suite == 'stress':
            cases = [('voice-100pct-250', 250, 100)]
        for name, clients, speakers in cases:
            capture = self.out / name
            self.run(name, workload_command(self.args, capture, clients, speakers))
            if summarize_workload(capture, self.out, self.failures) and speakers:
                self.run(name + '-voice-validation', [sys.executable, str(PERF / 'analyze-windows-voice.py'),
                                                       str(capture), '--audio-folder', str(self.args.audio)])

    def record(self, capture):
        cmd = workload_command(self.args, capture, 1500)
        write_json(self.out / 'harness.command.json', cmd)
        with (self.out / 'harness.log').open('w') as log, ProcessTree() as owner:
            harness = owner.start(cmd, env=self.env, stdout=log, stderr=subprocess.STDOUT)
            try:
                deadline = time.monotonic() + 420
                while not (capture / 'observe-start.marker').exists():
                    if harness.poll() is not None or time.monotonic() >= deadline:
                        raise RuntimeError('profile workload did not start measurement')
                    time.sleep(.2)
                ids = json.loads((capture / 'processes.json').read_text(encoding='utf-8'))
                profiles = {}
                for label in ('server', 'client'):
                    command = ['perf', 'record', '-q', '-F', '199', '-e', 'cycles:u', '--call-graph',
                               'dwarf,8192', '-p', str(ids[label + '_pid']), '-o', str(self.out / (label + '.data')),
                               '--', 'sleep', '30']
                    profiles[label] = owner.start(command, stderr=log)
                for label, process in profiles.items():
                    if process.wait(timeout=60):
                        self.failures.append(label + '-perf-record')
                if harness.wait(timeout=100):
                    self.failures.append('profile-harness')
            finally:
                # Allow the inner harness to unwind its own server and client groups.
                owner.stop(harness, timeout=30)

    def profile(self):
        capture = self.out / 'avatar-1500'
        try:
            self.record(capture)
        except (OSError, RuntimeError, ValueError, KeyError, subprocess.TimeoutExpired) as error:
            self.failures.append('profile-workload')
            (self.out / 'profile-error.txt').write_text(str(error) + '\n', encoding='utf-8')
        summarize_workload(capture, self.out, self.failures, profile=True)
        for label in ('server', 'client'):
            data = self.out / (label + '.data')
            if label + '-perf-record' in self.failures or not data.is_file() or not data.stat().st_size:
                self.failures.append(label + '-perf-report')
                continue
            command = ['perf', 'report', '--stdio', '--no-children', '--percent-limit', '0.5', '-i', str(data)]
            with (self.out / (label + '.report.txt')).open('w') as report:
                if subprocess.run(command, stdout=report, stderr=subprocess.DEVNULL, timeout=600).returncode:
                    self.failures.append(label + '-perf-report')

    def execute(self):
        args = self.args
        self.out.mkdir(parents=True)
        manifest = {
            'suite': args.suite,
            'binaries': {name: sha256(args.binaries / name) for name in args.required},
            'client_sha256': sha256(args.client),
            'fixture_sha256': sha256(SERVER_CONFIG),
            'audio_sha256': {path.name: sha256(path) for path in sorted(args.audio.glob('*.opus'))
                             if path.is_file()} if args.audio else {},
        }
        write_json(self.out / 'manifest.json', manifest)
        try:
            if args.suite == 'micro':
                self.micro()
            elif args.suite == 'profile':
                self.profile()
            else:
                self.live()
        except BaseException:
            self.failures.append('suite-interrupted')
            raise
        finally:
            write_json(self.out / 'suite-status.json', {'failed_commands': self.failures})
        return 1 if self.failures else 0


def main(argv=None):
    suite = Suite(parse_options(argv))
    with interruptible():
        return suite.execute()
