package motion

import (
	"bytes"
	"database/sql"
	"errors"
	"image/jpeg"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"

	"github.com/zerolink-m/zerohome-go/internal/cluster/worker"
	"github.com/zerolink-m/zerohome-go/internal/media/motionstore"
	"github.com/zerolink-m/zerohome-go/internal/motion"
	"github.com/zerolink-m/zerohome-go/internal/notify"
	"github.com/zerolink-m/zerohome-go/internal/store"
	"github.com/zerolink-m/zerohome-go/internal/testmysql"
)

func privateMotionMySQL(t *testing.T) (*sql.DB, func(string)) {
	t.Helper()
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
	exec(`UPDATE users SET push='telegram', push_metadata=JSON_OBJECT('telegram',JSON_OBJECT('bot_token','fixture','telegram_id',1001)) WHERE id=1`)
	exec(`INSERT INTO cams (id,owner,enabled,port,username,password,updated_at,added_at) VALUES (7,1,1,0,'','',1,1)`)
	exec(`INSERT INTO push_settings (user_id,device_type,device_id,motion_detection_enabled,created_at,updated_at)
		VALUES (1,'cams',7,1,1,1)`)
	return db, exec
}

// ZEROHOME_STORE_TEST_MYSQLD=/usr/sbin/mysqld go test -count=1 -run TestLiveMotionPhotosMySQL ./internal/cluster/motion
func TestLiveMotionPhotosMySQL(t *testing.T) {
	if _, err := os.Stat("/usr/bin/ffmpeg"); os.IsNotExist(err) {
		t.Skip(err)
	}
	db, exec := privateMotionMySQL(t)
	// Mirror the controlled runner's token at the SQL write boundary.
	exec("INSERT INTO assignments (`function`,resource_id,owner_node_id,holder,generation,expires_at) VALUES ('motion',7,'node','live-probe',42,UNIX_TIMESTAMP()+120)")
	root := t.TempDir()
	local, err := motionstore.Open(root, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer local.Close()
	repo := store.Store{DB: db}
	writer, err := LocalPhotoWriter(repo, local)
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
	total := 0
	for _, name := range []string{"after_write", "opt_out"} {
		t.Run(name, func(t *testing.T) {
			colors := runLiveMotionWorker(t, writer, false)
			total += len(colors)
			counts(t, total)
			var jobs []int64
			var want []motionUpload
			rows, err := db.QueryContext(t.Context(), `SELECT j.id, j.message, e.photo_key FROM motion_events e
				JOIN notification_jobs j ON j.photo_key=e.photo_key AND j.device_id=e.cam_id
				WHERE e.cam_id=7 AND e.object_type='person' AND e.bbox_x=160 AND e.photo_state='ready'
				AND e.notified_user_ids='[1]' AND j.kind='motion' AND j.device_type='cams' AND j.state='pending'
				AND j.payload->>'$.object_type'='person' AND j.payload->>'$.user_ids'='[1]' ORDER BY e.id`)
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			for _, color := range colors {
				var jobID int64
				var caption, key string
				if !rows.Next() {
					t.Fatalf("missing ready event and pending job: %v", rows.Err())
				}
				if err := rows.Scan(&jobID, &caption, &key); err != nil {
					t.Fatal(err)
				}
				data, err := local.GetScoped(7, key)
				if err != nil {
					t.Fatal(err)
				}
				jobs = append(jobs, jobID)
				want = append(want, motionUpload{caption, data})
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

			// Change only consent, after verifying the original job still includes the owner.
			if name == "opt_out" {
				if _, err := db.ExecContext(t.Context(), `UPDATE push_settings SET enabled=0 WHERE user_id=1 AND device_type='cams' AND device_id=7`); err != nil {
					t.Fatal(err)
				}
				want = nil
			}
			capture := new(motionCapture)
			sender, err := notify.NewTelegramWorker(repo, local, capture, "motion-test", 1)
			if err != nil {
				t.Fatal(err)
			}
			if n, err := sender.DeliverBatch(t.Context()); err != nil || n != len(jobs) {
				t.Fatalf("settled %d of %d jobs: %v", n, len(jobs), err)
			}
			if capture.calls != len(want) || len(capture.uploads) != len(want) {
				t.Fatalf("transport calls=%d uploads=%d want=%d", capture.calls, len(capture.uploads), len(want))
			}
			for i, upload := range capture.uploads {
				if upload.caption != want[i].caption || !bytes.Equal(upload.photo, want[i].photo) {
					t.Fatalf("job %d did not deliver the stored JPEG and caption", jobs[i])
				}
			}
			for _, id := range jobs {
				var settled bool
				err := db.QueryRowContext(t.Context(), `SELECT state='sent' AND claimed_by='motion-test' AND attempts=1 AND claimed_generation=1
					FROM notification_jobs WHERE id=?`, id).Scan(&settled)
				if err != nil || !settled {
					t.Fatalf("job %d not settled: %v", id, err)
				}
			}
		})
	}
}

type motionUpload struct {
	caption string
	photo   []byte
}

// Serial, in-memory transport only. No HTTP client or network fallback.
type motionCapture struct {
	calls   int
	uploads []motionUpload
}

func (c *motionCapture) RoundTrip(r *http.Request) (*http.Response, error) {
	defer r.Body.Close()
	c.calls++
	if r.Method != http.MethodPost || r.URL.String() != "https://api.telegram.org/botfixture/sendPhoto" {
		return nil, errors.New("unexpected motion delivery request")
	}
	if err := r.ParseMultipartForm(1 << 20); err != nil {
		return nil, err
	}
	defer r.MultipartForm.RemoveAll()
	if r.FormValue("chat_id") != "1001" {
		return nil, errors.New("incorrect motion recipient")
	}
	file, _, err := r.FormFile("photo")
	if err != nil {
		return nil, err
	}
	defer file.Close()
	photo, err := io.ReadAll(file)
	if err != nil {
		return nil, err
	}
	c.uploads = append(c.uploads, motionUpload{r.FormValue("caption"), photo})
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{"ok":true}`))}, nil
}
