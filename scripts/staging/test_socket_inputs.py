"""Offline negative controls: no valid schema, service startup or Docker needed."""
from pathlib import Path
import subprocess
import tempfile
import unittest


SCRIPT = Path(__file__).with_name('socket-smoke.sh').resolve()


class SocketInputTest(unittest.TestCase):
    def reject(self, args, expected, code=1):
        run = subprocess.run(['/bin/bash', str(SCRIPT), *args], env={'PATH': '/usr/bin:/bin'},
                             capture_output=True, text=True, timeout=5)
        self.assertEqual(run.returncode, code, run.stderr)
        self.assertIn(expected, run.stderr)
        self.assertNotIn('PASS', run.stdout + run.stderr)

    def test_media_without_export(self):
        self.reject(['--media'], 'ordinary-media=BLOCKED', 2)

    def test_auth_rollback_without_export(self):
        self.reject(['--auth-rollback'], 'auth-rollback=BLOCKED', 2)
        with tempfile.TemporaryDirectory() as folder:
            missing = Path(folder) / 'missing'
            self.reject(['--auth-rollback', '0' * 64, '--disposable-dump', missing,
                         '--provenance', missing], 'auth-rollback=BLOCKED', 2)

    def test_reject_inputs_before_startup(self):
        with tempfile.TemporaryDirectory() as folder:
            dummy = Path(folder).resolve() / 'not-a-dump'
            dummy.write_text('invalid input\n')
            link = dummy.with_name('link')
            link.symlink_to(dummy)
            for mode in ('--media', '--startup-only', '--auth-rollback'):
                with self.subTest(mode=mode):
                    args = [mode, '0' * 64, '--disposable-dump', dummy, '--provenance', dummy]
                    self.reject(args, 'Provenance does not match')
                    self.reject([mode, 'not-a-digest', *args[2:]], 'independently reviewed SHA-256')
                    for i in (3, 5):
                        bad = args.copy()
                        bad[i] = link
                        self.reject(bad, 'not symlinks')
                    dummy.write_bytes(b'x' * 4097)
                    self.reject(args, 'Invalid provenance file size')
                    dummy.write_text('invalid input\n')


if __name__ == '__main__':
    unittest.main()
