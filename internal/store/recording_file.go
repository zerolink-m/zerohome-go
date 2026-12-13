package store

import "context"

// ReadSharedCameraRecordingDirectory resolves the camera after the caller has
// authorized an exact recording scope with CheckShareAccess. Unlike session
// access, a live share does not require ownership or an invitation.
func (s Store) ReadSharedCameraRecordingDirectory(ctx context.Context, id int64) (CameraRecordingDirectory, error) {
	return s.readRecordingDirectory(ctx, selectCameraRecordingDirectory+` AND (cam.connection_resource_id IS NULL OR cam.enabled = 1)`, id)
}
