#!/usr/bin/env python3
"""Offline component gate, not a migrated-schema or full-stack acceptance test."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]
CASES = {
    'cmd/zerohome-media-worker': ('TestDescriptorRejects', 'TestPipeRestrictions', 'TestChildIsolation',
                                  'TestWorkerProcess', 'TestWorkerProcess/signal', 'TestWorkerProcess/eof',
                                  'TestWorkerProcess/consumer-closed', 'TestWorkerProcess/invalid-source'),
    'internal/httpapi': ('TestCameraCapabilitiesFFmpeg', 'TestCameraSnapshotFFmpeg',
                         'TestWebRTCLiveFFmpegLoopback', 'TestFFmpegRotatedRecordingHTTP',
                         'TestMediaWorkerWire', 'TestMediaWorkerDelivery',
                         'TestMediaWorkerIdentity', 'TestMediaWorkerWriteFailures',
                         'TestSupervisedMediaRejectsUnboundPin', 'TestSupervisedMediaRestart',
                         'TestSupervisedMediaWorkersRouting', 'TestSupervisedMediaWorkersShutdown'),
    'internal/cluster/relay': ('TestRecordingRelayWorkerLifecycle',),
    'internal/cluster/motion': ('TestLiveMotionWorker', 'TestLiveMotionWorker/cancel',
                                'TestLiveMotionWorker/lease_loss'),
    'internal/media/motionframes': ('TestSyntheticGenerationLoss', 'TestIdleShutdown',
                                    'TestLiveSubscriptionSkipsCachedVideo'),
    'internal/media/workerpipe': ('TestRejectStaleGeneration',
                                  'TestResetFencesQueuedWriteBeforeCancellation',
                                  'TestProduceSynthetic'),
}


# Run separately without fixture build tags: the ordinary CLI must be exercised.
MYSQL_CASES = {
    'internal/httpapi': ('TestStandaloneMediaWorkersMySQL', 'TestAccountPoolReopenMySQL', 'TestCameraMetadataMySQL',
                         'TestCameraMotionControlMySQL', 'TestCameraMotionControlRunNodeMySQL',
                         'TestMotionEventDeleteMySQL', 'TestManualSwitchMySQL', 'TestDisabledConnectionMySQL'),
    'internal/cluster/connections': ('TestRunNodeMySQL',),
    'cmd/zerohome': ('TestReadinessMySQL', 'TestConnectionClusterMySQL', 'TestConnectionClusterTakeoverMySQL',
                     'TestTuyaManualSyncMySQL', 'TestTuyaManualSyncMySQL/default', 'TestTuyaManualSyncMySQL/missing',
                     'TestTuyaManualSyncMySQL/invalid', 'TestTuyaManualSyncMySQL/wrong', 'TestTuyaManualSyncMySQL/enabled',
                     'TestMultiMediaConfig', 'TestMultiMediaDescriptors', 'TestMultiMediaProcess',
                     'TestMultiMediaProcess/owner', 'TestMultiMediaProcess/header', 'TestMultiMediaProcess/shutdown',
                     'TestMultiMediaProcess/transfer', 'TestMultiMediaProcess/revoke',
                     'TestMediaProcess', 'TestMediaProcess/startup', 'TestMediaProcess/EOF',
                     'TestMediaProcess/source', 'TestMediaProcess/produce', 'TestMediaProcess/worker',
                     'TestStandaloneTelegramMySQL', 'TestStandaloneTelegramMySQL/drain',
                     'TestStandaloneTelegramMySQL/opt_out_before_poll', 'TestStandaloneTelegramMySQL/cluster_before_poll',
                     'TestStandaloneTelegramMySQL/opt_out_between_recipients',
                     'TestStandaloneTelegramMySQL/cluster_between_recipients',
                     'TestStandaloneTelegramMySQL/shutdown_during_second_request'),
    'internal/cluster/camera': ('TestRunNodeRecordingOnlyMySQL', 'TestRunNodeRecordingOnlyMySQL/cancel',
                                'TestRunNodeRecordingOnlyMySQL/lease_loss',
                                'TestRunNodeRecordingPublicationFence',
                                'TestRunNodeRecordingPublicationFence/replacement',
                                'TestRunNodeRecordingPublicationFence/owner',
                                'TestRunNodeRecordingPublicationFence/holder',
                                'TestRunNodeRecordingPublicationFence/generation',
                                'TestRunNodeRecordingPublicationFence/expiry_after_lock_wait'),
    'internal/cluster/runtime': ('TestNodePrivateMySQL', 'TestRuntimePrivateMySQLHandoff'),
    'internal/cluster/motion': ('TestLivePreferencesMySQL', 'TestPhotoFactoryMySQL',
                                'TestLiveMotionPhotosMySQL', 'TestLiveMotionPhotosMySQL/before_write',
                                'TestLiveMotionPhotosMySQL/after_write', 'TestLiveMotionPhotosMySQL/opt_out',
                                'TestRunNodeMotionMySQL', 'TestRunNodeMotionMySQL/cancel',
                                'TestRunNodeMotionMySQL/lease_loss', 'TestMotionPhotoBeforeRenewalMySQL',
                                'TestMotionPhotoBeforeRenewalMySQL/expires_while_waiting_for_lock',
                                'TestS3PhotoWriterMySQL', 'TestS3PhotoWriterMySQL/stale',
                                'TestS3PhotoWriterMySQL/retry', 'TestS3PhotoWriterMySQL/lost',
                                'TestS3PhotoWriterMySQL/cancel', 'TestS3PhotoWriterMySQL/cleanup_error',
                                'TestS3PhotoWriterMySQL/already_ready', 'TestS3PhotoTelegramMySQL',
                                'TestS3PhotoTelegramMySQL/deliver', 'TestS3PhotoTelegramMySQL/opt_out',
                                'TestS3PhotoTelegramMySQL/cancel_get'),
    'internal/notify': ('TestTelegramWorkerMySQL', 'TestTelegramWorkerMySQL/revoke_and_retry',
                        'TestTelegramWorkerMySQL/claim_expires_between_recipients'),
}


def main(argv=()):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--private-mysqld', type=Path, help='absolute path to trusted local MySQL 8.4 server')
    parser.add_argument('--worker-kill', action='store_true',
                        help='require abrupt loss of the isolated synthetic worker (Linux namespaces and pidfd)')
    args = parser.parse_args(argv)
    binary = args.private_mysqld
    if args.worker_kill and binary is None:
        parser.error('--worker-kill requires --private-mysqld')
    if binary is not None and not (binary.is_absolute() and binary.is_file() and os.access(binary, os.X_OK)):
        parser.error('expected an executable absolute mysqld path')
    # The test binaries set child-mode selectors themselves. Never inherit them.
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(('ZEROHOME_', 'WORKER_TEST_', 'ZH_TEST_MEDIA_', 'ZH_PARENT_'))
           and k != 'ZH_NAMESPACE_INIT'}
    env.update(GOWORK='off', GOFLAGS='', GOPROXY='off', GOTOOLCHAIN='local',
               ZEROHOME_TEST_FFMPEG='1')
    if run_cases(CASES, env, ['-tags=webrtc_fixture']):
        return 1
    if binary is None:
        return 0
    env.update(ZEROHOME_STORE_TEST_MYSQLD=str(binary), ZEROHOME_NOTIFY_TEST_MYSQLD=str(binary),
               ZEROHOME_RUNTIME_TEST_MYSQLD=str(binary))
    cases = MYSQL_CASES.copy()
    if args.worker_kill:
        env['ZEROHOME_TEST_WORKER_KILL'] = '1'
        cases['cmd/zerohome'] += ('TestMediaProcess/worker-kill',)
        cases['internal/media/workersupervisor'] = ('TestOrdinaryWorker',)
        cases['internal/httpapi'] += ('TestSupervisedOrdinaryWorker',)
    return run_cases(cases, env, [])


def run_cases(cases, env, flags):
    for package, names in cases.items():
        # Go splits -run at slashes. Select parents and verify subtests in the event stream.
        parents = [name for name in names if '/' not in name]
        run = subprocess.run(['go', 'test', '-mod=readonly', '-race', '-json', '-count=1',
                              *flags, '-timeout=180s', '-run', '^(' + '|'.join(parents) + ')$', './' + package],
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
    sys.exit(main(sys.argv[1:]))
