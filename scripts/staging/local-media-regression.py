#!/usr/bin/env python3
"""Offline component gate, not a migrated-schema or full-stack acceptance test."""
import json
import os
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]
CASES = {
    'internal/httpapi': ('TestCameraSnapshotFFmpeg', 'TestWebRTCLiveFFmpegLoopback',
                         'TestMediaWorkerWire', 'TestMediaWorkerDelivery',
                         'TestMediaWorkerIdentity', 'TestMediaWorkerWriteFailures'),
    'internal/cluster/relay': ('TestRecordingRelayWorkerLifecycle',),
    'internal/cluster/motion': ('TestLiveMotionWorker', 'TestLiveMotionWorker/cancel',
                                'TestLiveMotionWorker/lease_loss'),
    'internal/media/motionframes': ('TestSyntheticGenerationLoss', 'TestIdleShutdown',
                                    'TestLiveSubscriptionSkipsCachedVideo'),
    'internal/media/workerpipe': ('TestRejectStaleGeneration',
                                  'TestResetFencesQueuedWriteBeforeCancellation',
                                  'TestProduceSynthetic'),
}


def main():
    env = {k: v for k, v in os.environ.items() if not k.startswith('ZEROHOME_')}
    env.update(GOWORK='off', GOFLAGS='', GOPROXY='off', GOTOOLCHAIN='local',
               ZEROHOME_TEST_FFMPEG='1')
    for package, names in CASES.items():
        # Go splits -run at slashes. Select parents and verify subtests in the event stream.
        parents = [name for name in names if '/' not in name]
        run = subprocess.run(['go', 'test', '-mod=readonly', '-race', '-json', '-count=1',
                              '-tags=webrtc_fixture', '-timeout=180s', '-run', '^(' + '|'.join(parents) + ')$', './' + package],
                             cwd=ROOT, env=env, stdout=subprocess.PIPE, check=False)
        passed = set()
        package_passed = False
        for line in run.stdout.splitlines():
            event = json.loads(line)
            name = event.get('Test', '')
            if event['Action'] == 'pass' and event.get('Package') == 'github.com/zerolink-m/zerohome-go/' + package:
                if not name:
                    package_passed = True
                elif name in names:
                    passed.add(name)
            if event['Action'] in ('skip', 'fail'):
                print(f"{package}: {event['Action']} {name}", file=sys.stderr)
                return 1
            if event['Action'] in ('output', 'build-output') and run.returncode:
                print(event.get('Output', ''), end='', file=sys.stderr)
        missing = sorted(set(names) - passed)
        if run.returncode or missing or not package_passed:
            print(f'{package}: exit={run.returncode}, package_passed={package_passed}, unconfirmed={missing}', file=sys.stderr)
            return 1
        print(f'{package}: {len(passed)} named tests passed')
    return 0


if __name__ == '__main__':
    sys.exit(main())
