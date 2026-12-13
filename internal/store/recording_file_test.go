package store

import (
	"context"
	"database/sql/driver"
	"errors"
	"testing"
)

func TestSharedCameraRecordingDirectory(t *testing.T) {
	const id int64 = 7
	const query = selectCameraRecordingDirectory + ` AND (cam.connection_resource_id IS NULL OR cam.enabled = 1)`
	const path = "/operator-root/camera"
	for _, tc := range []struct {
		name string
		row  []driver.Value
		want string
		err  error
	}{
		{"shared local recording", []driver.Value{nil, int64(1), "local", []byte(`{"local":{"path":"` + path + `"}}`)}, path, nil},
		{"camera absent", nil, "", ErrCameraNotFound},
		{"cloud recording rejected", []driver.Value{int64(10), int64(1), "local", nil}, "", ErrRecordingCloudCamera},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := step{kind: "query", query: query, args: []any{id}}
			if tc.row != nil {
				st.data = [][]driver.Value{tc.row}
			}
			s := testStore(t, st)
			got, err := s.ReadSharedCameraRecordingDirectory(context.Background(), id)
			if !errors.Is(err, tc.err) || got.Path != tc.want {
				t.Fatalf("got %#v, %v; want %q, %v", got, err, tc.want, tc.err)
			}
		})
	}
}
