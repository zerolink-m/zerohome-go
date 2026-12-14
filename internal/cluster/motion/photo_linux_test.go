package motion

import (
	"bytes"
	"errors"
	"image/jpeg"
	"os"
	"strings"
	"testing"

	"github.com/zerolink-m/zerohome-go/internal/cluster/worker"
	"github.com/zerolink-m/zerohome-go/internal/media/motionstore"
	"github.com/zerolink-m/zerohome-go/internal/motion"
	"github.com/zerolink-m/zerohome-go/internal/store"
	"github.com/zerolink-m/zerohome-go/internal/testmysql"
)

// ZEROHOME_STORE_TEST_MYSQLD=/usr/sbin/mysqld go test -count=1 -run TestLiveMotionPhotosMySQL ./internal/cluster/motion
func TestLiveMotionPhotosMySQL(t *testing.T) {
	if _, err := os.Stat("/usr/bin/ffmpeg"); os.IsNotExist(err) {
		t.Skip(err)
	}
	server := testmysql.Start(t)
	if _, err := server.Admin.ExecContext(t.Context(), "CREATE DATABASE motion_test"); err != nil {
		t.Fatal(err)
	}
	db := server.Open(t, "motion_test")
	exec := func(stmt string) {
		t.Helper()
		if _, err := db.ExecContext(t.Context(), stmt); err != nil {
			t.Fatal(err)
		}
	}
	ddl, err := os.ReadFile("../../store/testdata/private_mutations.sql")
	if err != nil {
		t.Fatal(err)
	}
	for stmt := range strings.SplitSeq(string(ddl), ";") {
		if strings.TrimSpace(stmt) != "" {
			exec(stmt)
		}
	}
	exec(`INSERT INTO users (id,name,surname,email,password,updated_at,added_at,motion_detection_allowed)
		VALUES (1,'A','B','owner@example.test','',1,1,1)`)
	exec(`INSERT INTO cams (id,owner,enabled,port,username,password,updated_at,added_at) VALUES (7,1,1,0,'','',1,1)`)
	exec(`INSERT INTO push_settings (user_id,device_type,device_id,motion_detection_enabled,created_at,updated_at)
		VALUES (1,'cams',7,1,1,1)`)
	root := t.TempDir()
	local, err := motionstore.Open(root, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer local.Close()
	writer, err := LocalPhotoWriter(store.Store{DB: db}, local)
	if err != nil {
		t.Fatal(err)
	}
	counts := func(t *testing.T, want int) {
		t.Helper()
		var events, jobs int
		err := db.QueryRowContext(t.Context(), `SELECT (SELECT COUNT(*) FROM motion_events), (SELECT COUNT(*) FROM notification_jobs)`).Scan(&events, &jobs)
		if err != nil || events != want || jobs != want {
			t.Fatalf("events=%d jobs=%d want=%d: %v", events, jobs, want, err)
		}
	}
	t.Run("before_write", func(t *testing.T) {
		if _, err := writer(t.Context(), 7, store.MotionDetection{}, motion.Frame{}); !errors.Is(err, worker.ErrFenced) {
			t.Fatalf("unleased write: %v", err)
		}
		runLiveMotionWorker(t, writer, true)
		counts(t, 0)
		if entries, err := os.ReadDir(root); err != nil || len(entries) != 0 {
			t.Fatalf("unexpected photo output: %v, %v", entries, err)
		}
	})
	t.Run("after_write", func(t *testing.T) {
		colors := runLiveMotionWorker(t, writer, false)
		counts(t, len(colors))
		rows, err := db.QueryContext(t.Context(), `SELECT e.photo_key FROM motion_events e
			JOIN notification_jobs j ON j.photo_key=e.photo_key AND j.device_id=e.cam_id
			WHERE e.cam_id=7 AND e.object_type='person' AND e.bbox_x=160 AND e.photo_state='ready'
			AND e.notified_user_ids='[1]' AND j.kind='motion' AND j.device_type='cams' AND j.state='pending'
			AND j.payload->>'$.object_type'='person' AND j.payload->>'$.user_ids'='[1]' ORDER BY e.id`)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		for _, color := range colors {
			var key string
			if !rows.Next() {
				t.Fatalf("missing ready event and pending job: %v", rows.Err())
			}
			if err := rows.Scan(&key); err != nil {
				t.Fatal(err)
			}
			data, err := local.GetScoped(7, key)
			if err != nil {
				t.Fatal(err)
			}
			img, err := jpeg.Decode(bytes.NewReader(data))
			if err != nil {
				t.Fatal(err)
			}
			r, g, b, _ := img.At(320, 180).RGBA()
			if img.Bounds().Dx() != 640 || img.Bounds().Dy() != 360 || g > 3000 || (color == "red" && (r < 60000 || b > 3000)) || (color == "blue" && (b < 60000 || r > 3000)) {
				t.Fatalf("wrong live photo: %v RGB=%d,%d,%d", img.Bounds(), r, g, b)
			}
		}
		if rows.Next() || rows.Err() != nil {
			t.Fatalf("unexpected join result: %v", rows.Err())
		}
	})
}
