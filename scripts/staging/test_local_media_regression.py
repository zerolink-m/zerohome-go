"""Check the media gate's interpretation of go test -json, without launching Go."""
import contextlib
import io
import json
from pathlib import Path
import runpy
import subprocess
import unittest
from unittest.mock import patch


class MediaGateTest(unittest.TestCase):
    def run_gate(self, change=None, exit_code=0):
        main = runpy.run_path(str(Path(__file__).with_name('local-media-regression.py')))['main']

        def simulate(args, **kwargs):
            package = 'github.com/zerolink-m/zerohome-go/' + args[-1].removeprefix('./')
            names = args[args.index('-run') + 1][2:-2].split('|')
            if 'TestWorkerProcess' in names:
                names.extend('TestWorkerProcess/' + mode for mode in ('signal', 'eof', 'consumer-closed', 'invalid-source'))
            if 'TestLiveMotionWorker' in names:
                names = ['TestLiveMotionWorker/cancel', 'TestLiveMotionWorker/lease_loss', *names]
            events = [dict(Package=package, Action='pass', Test=name) for name in names]
            events.append(dict(Package=package, Action='pass'))
            if change:
                change(events)
            output = b'\n'.join(json.dumps(event).encode() for event in events)
            return subprocess.CompletedProcess(args, exit_code, stdout=output)

        with patch.object(subprocess, 'run', side_effect=simulate), \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            return main()

    def test_complete(self):
        self.assertEqual(self.run_gate(), 0)

    def test_missing_camera_isolation_evidence(self):
        for missing in ('TestSupervisedMediaWorkersRouting', 'TestSupervisedMediaWorkersShutdown'):
            def omit(events):
                events[:] = [e for e in events if e.get('Test') != missing]
            with self.subTest(missing=missing):
                self.assertNotEqual(self.run_gate(omit), 0)

    def test_parent_pass_without_lease_loss(self):
        def omit_lease_loss(events):
            events[:] = [e for e in events if e.get('Test') != 'TestLiveMotionWorker/lease_loss']
        self.assertNotEqual(self.run_gate(omit_lease_loss), 0)

    def test_private_mysql_is_untagged_and_requires_playback(self):
        gate = runpy.run_path(str(Path(__file__).with_name('local-media-regression.py')))
        seen = set()

        def simulate(args, **kwargs):
            env = kwargs['env']
            for key in ('ZEROHOME_MYSQL_DSN', 'WORKER_TEST_BIN', 'WORKER_TEST_CHILD', 'ZH_TEST_MEDIA_CHILD'):
                self.assertNotIn(key, env)
            package = args[-1].removeprefix('./')
            private = 'ZEROHOME_STORE_TEST_MYSQLD' in env
            if private:
                self.assertFalse(any(flag.startswith('-tags') for flag in args))
                self.assertEqual(env['ZEROHOME_STORE_TEST_MYSQLD'], '/bin/true')
                self.assertEqual(env['ZEROHOME_NOTIFY_TEST_MYSQLD'], '/bin/true')
                self.assertEqual(env['ZEROHOME_RUNTIME_TEST_MYSQLD'], '/bin/true')
                seen.add(package)
            self.assertNotIn('ZH_NAMESPACE_INIT', env)
            self.assertNotIn('ZH_PARENT_pid', env)
            if package == 'internal/media/workersupervisor':
                self.assertEqual(env.get('ZEROHOME_TEST_WORKER_KILL'), '1')
                names = ('TestOrdinaryWorker',)
            else:
                names = gate['MYSQL_CASES' if private else 'CASES'][package]
                if package == 'cmd/zerohome' and env.get('ZEROHOME_TEST_WORKER_KILL') == '1':
                    names += ('TestMediaProcess/worker-kill',)
                if package == 'internal/httpapi' and env.get('ZEROHOME_TEST_WORKER_KILL') == '1':
                    names += ('TestSupervisedOrdinaryWorker',)
            path = 'github.com/zerolink-m/zerohome-go/' + package
            events = [dict(Package=path, Action='pass', Test=n) for n in names if n != missing]
            events.append(dict(Package=path, Action='pass'))
            return subprocess.CompletedProcess(args, 0, stdout=b'\n'.join(json.dumps(e).encode() for e in events))

        inherited = {'ZEROHOME_MYSQL_DSN': 'must-not-inherit', 'WORKER_TEST_BIN': 'fixture',
                     'WORKER_TEST_CHILD': '1', 'ZH_TEST_MEDIA_CHILD': 'worker',
                     'ZH_NAMESPACE_INIT': '1', 'ZH_PARENT_pid': 'fixture'}
        with patch.dict('os.environ', inherited), \
                patch.object(subprocess, 'run', side_effect=simulate), \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            missing = None
            self.assertEqual(gate['main'](['--private-mysqld', '/bin/true']), 0)
            self.assertEqual(seen, {'cmd/zerohome', 'internal/httpapi', 'internal/cluster/motion',
                                    'internal/cluster/runtime', 'internal/cluster/camera',
                                    'internal/cluster/connections', 'internal/notify'})
            isolated = ['--private-mysqld', '/bin/true', '--worker-kill']
            self.assertEqual(gate['main'](isolated), 0)
            for missing in ('TestMediaProcess/worker-kill', 'TestOrdinaryWorker', 'TestSupervisedOrdinaryWorker'):
                self.assertNotEqual(gate['main'](isolated), 0)
            self.assertEqual(gate['main'](['--private-mysqld', '/bin/true']), 0)
            for missing in ('TestMediaProcess/produce', 'TestMediaProcess/worker',
                            'TestMultiMediaDescriptors', 'TestMultiMediaProcess/transfer', 'TestMultiMediaProcess/revoke',
                            'TestStandaloneMediaWorkersMySQL', 'TestAccountPoolReopenMySQL', 'TestCameraMetadataMySQL',
                            'TestCameraMotionControlMySQL', 'TestCameraMotionControlRunNodeMySQL',
                            'TestMotionEventDeleteMySQL', 'TestManualSwitchMySQL', 'TestDisabledConnectionMySQL',
                            'TestNodePrivateMySQL', 'TestRuntimePrivateMySQLHandoff',
                            'TestReadinessMySQL', 'TestConnectionClusterTakeoverMySQL',
                            'TestRunNodeMySQL', 'TestTuyaManualSyncMySQL/wrong',
                            'TestRunNodeRecordingOnlyMySQL/lease_loss',
                            'TestRunNodeRecordingPublicationFence/replacement',
                            'TestRunNodeRecordingPublicationFence/expiry_after_lock_wait',
                            'TestStandaloneTelegramMySQL/cluster_between_recipients',
                            'TestLiveMotionPhotosMySQL/opt_out', 'TestS3PhotoWriterMySQL/stale',
                            'TestS3PhotoTelegramMySQL/opt_out', 'TestS3PhotoTelegramMySQL/cancel_get',
                            'TestTelegramWorkerMySQL/claim_expires_between_recipients'):
                with self.subTest(missing=missing):
                    self.assertNotEqual(gate['main'](['--private-mysqld', '/bin/true']), 0)

    def test_nonzero_exit(self):
        self.assertNotEqual(self.run_gate(exit_code=1), 0)

    def test_incomplete_or_contradictory_evidence(self):
        cases = {
            'missing test': lambda events: events.pop(0),
            'missing package pass': lambda events: events.pop(),
            'wrong package': lambda events: events[0].update(Package='other'),
            'skipped subtest': lambda events: events.insert(0, dict(events[0], Action='skip', Test=events[0]['Test'] + '/child')),
            'failure despite exit zero': lambda events: events.insert(0, dict(events[0], Action='fail')),
        }
        for name, change in cases.items():
            with self.subTest(name=name):
                self.assertNotEqual(self.run_gate(change), 0)


if __name__ == '__main__':
    unittest.main()
