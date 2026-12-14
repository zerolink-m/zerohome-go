"""Synthetic tests: no Docker, fixture processes, toolchain, or network."""

import contextlib
import importlib.util
import io
import json
import os
from pathlib import Path
import signal
import stat
import subprocess
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import patch

HERE = Path(__file__).parent
SPEC = importlib.util.spec_from_file_location('acceptance', HERE / 'acceptance.py')
runner = importlib.util.module_from_spec(SPEC)
# Do not leave a bytecode file in the checkout.
exec(compile(Path(SPEC.origin).read_bytes(), SPEC.origin, 'exec'), runner.__dict__)


def events(gate, omit=None, action='pass'):
    package = 'github.com/zerolink-m/zerohome-go/' + runner.PACKAGES[gate][2:]
    result = []
    for test in runner.TESTS[gate]:
        if test != omit:
            result += [dict(Action='run', Test=test, Package=package), dict(Action=action, Test=test, Package=package)]
    result += [dict(Action='pass', Package=package)]
    return '\n'.join(map(json.dumps, result))


class EvidenceTests(unittest.TestCase):
    def test_readiness_evidence_is_mandatory(self):
        marker = 'PASS: Go readiness returned empty HTTP 200'
        for gate in ('cli-smoke', 'socket-smoke'):
            with self.subTest(gate=gate):
                output = '\n'.join(runner.MARKERS[gate])
                runner.verify_output(gate, output)
                with self.assertRaises(runner.Failed):
                    runner.verify_output(gate, output.replace(marker, ''))

    def test_inventory_covers_non_go_inputs(self):
        inventory = runner.source_inventory()
        for path in ('internal/motion/onnx_worker.py', 'internal/store/testdata/private_mutations.sql',
                     'scripts/staging/binary-rollback-smoke.py', 'scripts/staging/local-media-regression.py'):
            with self.subTest(path=path):
                self.assertEqual(inventory.get(path), runner.digest(runner.REPO / path))

    def test_exact_named_events_required(self):
        for gate in runner.PACKAGES:
            runner.verify_output(gate, events(gate))
            with self.assertRaises(runner.Failed):
                runner.verify_output(gate, events(gate, omit=runner.TESTS[gate][-1]))
            with self.assertRaises(runner.Failed):
                runner.verify_output(gate, events(gate, action='skip'))
            for invalid in ('(cached)', 'warning: no tests to run', '[no test files]'):
                with self.assertRaises(runner.Failed):
                    runner.verify_output(gate, events(gate) + '\n' + json.dumps(dict(Action='output', Output=invalid)))

    def test_positive_driver_marker_does_not_replace_named_pass(self):
        gate = 'browser-vp8'
        marker = '    staging_browser_media_test.go:86: PASS: Chromium presented 5 synthetic VP8 frames (16x16, 0.25s media advance) via Go WebSocket/WebRTC; no React'
        summary = '\n--- PASS: TestStagingBrowserWebRTCPlayback (0.50s)\nPASS\n'
        runner.verify_output(gate, marker + summary)
        for invalid in (marker, summary, marker.replace('5 synthetic', '4 synthetic') + summary,
                        marker + summary.replace('--- PASS:', '--- SKIP:')):
            with self.assertRaises(runner.Failed):
                runner.verify_output(gate, invalid)

    def test_turn_timeout_is_not_auth_rejection(self):
        only_valid = 'PASS: TURN relay allocated at 127.0.0.1:49160\n'
        deny = 'PASS: wrong HMAC credentials denied by coturn (Allocate 401)\n'
        with self.assertRaises(runner.Failed):
            runner.verify_output('turn-allocation', only_valid + deny + 'expired timed out')
        runner.verify_output('turn-allocation', only_valid + deny +
                             'PASS: expired credentials denied by coturn (Allocate 441)\n')


class ProcessTests(unittest.TestCase):
    def setUp(self):
        self.restore_signals = {sig: signal.getsignal(sig) for sig in (signal.SIGHUP, signal.SIGINT, signal.SIGTERM)}
        self.supervisor = runner.Supervisor()

    def tearDown(self):
        for sig, previous in self.restore_signals.items():
            signal.signal(sig, previous)

    def command(self, shell, record, **kwargs):
        return self.supervisor.command(['/bin/bash', '-c', shell], {'PATH': '/usr/bin:/bin'}, '/', record, **kwargs)

    def test_actual_child_exit_not_replaced_by_positive_marker(self):
        record = {}
        with self.assertRaises(runner.Failed) as exc:
            self.command("printf 'PASS: premature assertion\\n'; exit 23", record)
        self.assertIn('premature assertion', exc.exception.output)
        self.assertEqual(record['exit_code'], 23)
        self.assertIsNone(record['signal'])
        self.assertFalse(record['timed_out'])

    def test_timeout_records_child_signal(self):
        record = {}
        with self.assertRaises(runner.Failed):
            self.command('exec /bin/sleep 10', record, limit=.1, grace=.2)
        self.assertTrue(record['timed_out'])
        self.assertIsNone(record['exit_code'])
        self.assertEqual(record['signal'], signal.SIGTERM)

    def test_interruption_forwards_signal_and_allows_trap(self):
        record = {}
        with tempfile.TemporaryDirectory() as work:
            path = Path(work) / 'cleaned'
            timer = threading.Timer(.3, os.kill, args=(os.getpid(), signal.SIGTERM))
            timer.start()
            try:
                with self.assertRaises(runner.Failed):
                    self.command(f"trap 'printf cleaned > {path}; exit 0' TERM; while :; do /bin/sleep .05; done",
                                 record, limit=3, grace=1)
            finally:
                timer.cancel()
                timer.join()
            self.assertEqual(path.read_text(), 'cleaned')
            self.assertEqual(record['exit_code'], 0)
            self.assertEqual(record['interrupted_by'], signal.SIGTERM)

    def test_orphan_is_not_success(self):
        record = {}
        with self.assertRaises(runner.Failed):
            self.command('/bin/sleep 10 </dev/null >/dev/null 2>&1 & exit 0', record)
        self.assertEqual(record['exit_code'], 0)
        self.assertEqual(record['process_cleanup'], 'uncertain')
        self.assertEqual(self.supervisor.orphans(), [])

    def test_short_lived_process_substitution_is_not_orphan_failure(self):
        self.assertEqual(self.command('exec > >(/bin/cat); printf final', {}), 'final')

    def test_failed_gate_is_persisted_and_remaining_gates_not_run(self):
        with tempfile.TemporaryDirectory() as work, contextlib.redirect_stdout(io.StringIO()), \
                patch.object(runner.tempfile, 'mkdtemp', return_value=work), \
                patch.object(runner, 'source_inventory', return_value={'new-untracked.go': 'hash'}):
            run = runner.Run(SimpleNamespace(mode='isolated', offline_reviewed=True))
            run.supervisor = self.supervisor
            run.env = run.user_env = {'PATH': '/usr/bin:/bin'}
            run.sources = {'new-untracked.go': 'hash'}
            run.inputs['local_images_before'] = {}
            run.image_state = lambda *args: {}
            run.inventory = lambda *args: {'container': set()}
            run.docker_baseline = run.inventory()
            run.preflight = lambda: None
            reached = []

            def workload(gate, row, env, user):
                reached.append(gate)
                script = "printf '%s\\n' 'PASS: premature assertion' 'private fixture secret'; exit 23"
                return run.local(row, 'gate', ['/bin/bash', '-c', script])

            run.workload = workload
            self.assertEqual(run.finish(run.execute()), 1)
            self.assertEqual(reached, ['cli-smoke'])
            manifest = Path(work) / 'manifest.json'
            raw = manifest.read_text()
            self.assertNotIn('private fixture secret', raw)
            saved = json.loads(raw)
            self.assertEqual(saved['gates']['cli-smoke']['commands']['gate']['exit_code'], 23)
            self.assertEqual(saved['gates']['cli-smoke']['status'], 'FAIL')
            self.assertEqual(saved['gates']['restore']['status'], 'NOT RUN')
            self.assertEqual(saved['full'], 'BLOCKED')
            self.assertEqual(stat.S_IMODE(manifest.stat().st_mode), 0o600)


class ProfileTests(unittest.TestCase):
    def test_socket_only_has_one_gate_and_no_docker_checks(self):
        with tempfile.TemporaryDirectory() as work, contextlib.redirect_stdout(io.StringIO()), \
                patch.object(runner.tempfile, 'mkdtemp', return_value=work), \
                patch.object(runner, 'source_inventory', return_value={}):
            run = runner.Run(SimpleNamespace(mode='socket-only', offline_reviewed=True))
            run.supervisor = SimpleNamespace(signal=None)
            run.env = run.user_env = {}
            run.sources = {}
            run.inputs['mysqld_version'] = '8.4.8'
            run.preflight = lambda: None
            run.workload = lambda gate, *_: '\n'.join(runner.MARKERS[gate])
            run.image_state = run.inventory = lambda *_: self.fail('unexpected Docker check')
            self.assertEqual(run.finish(run.execute()), 0)
            saved = json.loads((Path(work) / 'manifest.json').read_text())
            self.assertEqual(saved['ordered_gates'], ['socket-smoke'])
            self.assertEqual(saved['selected'], 'PASS')
            self.assertEqual(saved['full'], 'BLOCKED')

    def test_evidence_write_failure_is_nonzero(self):
        with tempfile.TemporaryDirectory() as work, contextlib.redirect_stdout(io.StringIO()), \
                patch.object(runner.tempfile, 'mkdtemp', return_value=work), \
                patch.object(runner, 'arguments', return_value=SimpleNamespace(mode='socket-only', offline_reviewed=True)), \
                patch.object(runner.Run, 'execute', side_effect=OSError('synthetic write failure')):
            self.assertEqual(runner.main(), 1)
            saved = json.loads((Path(work) / 'manifest.json').read_text())
            self.assertEqual(saved['selected'], 'FAIL')
            self.assertEqual(saved['full'], 'BLOCKED')


class CliTests(unittest.TestCase):
    def test_no_external_exec_for_plan_full_or_invalid_mode(self):
        for args, status in (([], 0), (['plan'], 0), (['plan', 'socket-only'], 0), (['full'], 1), (['unknown'], 2)):
            result = subprocess.run([HERE / 'acceptance.sh', *args], env={'PATH': '/nonexistent'},
                                    text=True, capture_output=True, check=False)
            self.assertEqual(result.returncode, status)
            if status < 2:
                self.assertTrue(runner.FULL.startswith('full=BLOCKED'))
                self.assertIn(runner.FULL, (result.stdout + result.stderr).splitlines())

    def test_missing_active_opt_in_refuses(self):
        for profile in ('isolated', 'socket-only'):
            result = subprocess.run([HERE / 'acceptance.sh', profile], text=True, capture_output=True, check=False)
            self.assertEqual(result.returncode, 2)
            self.assertNotIn('Private acceptance evidence:', result.stdout)


if __name__ == '__main__':
    os.umask(0o077)
    unittest.main()
