package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

func TestNotificationDeliveryPayload(t *testing.T) {
	ids := notificationUserIDs(json.RawMessage(`[2,1,2,null,true,"7",4.0,5e1,0,-1,2147483648,2147483647]`))
	if !slices.Equal(ids, []int64{1, 2, 2147483647}) {
		t.Fatalf("unexpected IDs: %v", ids)
	}
	for _, raw := range []string{`"my_filter"`, `true`, `1`, `{}`, `[]`} {
		if _, ok := notificationFilter(json.RawMessage(raw)); ok {
			t.Errorf("unexpected filter accepted: %s", raw)
		}
	}
	for _, key := range []string{"motion/2/a.jpg", "motion/1/../../a.jpg", "motion/1/hidden/leaf.jpg", "motion/1/.hidden"} {
		if validNotificationPhotoKey(1, key) {
			t.Errorf("unexpected key accepted: %s", key)
		}
	}
	if !validNotificationPhotoKey(1, "motion/1/a.jpg") || string(notificationInlinePhoto(json.RawMessage(`"YWJj"`))) != "abc" {
		t.Fatal("valid photo data rejected")
	}
	for _, raw := range []string{`"YWJj\n"`, `"YWJj="`, `true`, `null`, `"Yd=="`} {
		if notificationInlinePhoto(json.RawMessage(raw)) != nil {
			t.Errorf("invalid encoding was accepted: %s", raw)
		}
	}
	data, err := json.Marshal(NotificationDeliveryJob{Text: "private", PhotoKey: "private", Photo: []byte("private"), RecipientIDs: []int64{7}})
	if err != nil || string(data) != `{}` {
		t.Fatal("private job appeared in JSON")
	}
}

func TestNotificationDeliveryValidation(t *testing.T) {
	var s Store
	claim := NotificationClaim{ID: 1, NodeID: "Node", Generation: 1}
	ctx := t.Context()
	if _, err := s.LoadNotificationJob(ctx, NotificationClaim{}); err != ErrInvalidNotificationClaim {
		t.Fatalf("invalid claim result: %v", err)
	}
	if _, err := s.LoadNotificationJob(ctx, claim); err != ErrNoDB {
		t.Fatalf("nil DB result: %v", err)
	}
	canceled, cancel := context.WithCancelCause(ctx)
	cancel(ErrForbidden)
	if _, err := s.LoadNotificationJob(canceled, claim); err != context.Canceled {
		t.Fatalf("canceled result: %v", err)
	}
}

func TestNotificationDeliveryMySQL(t *testing.T) {
	socket := os.Getenv("ZEROHOME_NOTIFICATION_TEST_MYSQL_SOCKET")
	if socket == "" {
		t.Skip("set ZEROHOME_NOTIFICATION_TEST_MYSQL_SOCKET for disposable MySQL")
	}
	if filepath.Dir(filepath.Dir(socket)) != "/tmp" || !strings.HasPrefix(filepath.Base(filepath.Dir(socket)), "zerohome-notification-mysql.") || filepath.Base(socket) != "mysql.sock" {
		t.Fatal("requires a dedicated socket at /tmp/zerohome-notification-mysql.*/mysql.sock")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	cfg := mysql.NewConfig()
	cfg.User, cfg.Net, cfg.Addr = "root", "unix", socket
	control, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal("open scratch MySQL")
	}
	defer control.Close()
	var skipNetworking int
	if err := control.QueryRowContext(ctx, `SELECT @@skip_networking`).Scan(&skipNetworking); err != nil || skipNetworking != 1 {
		t.Fatal("requires a socket-only scratch MySQL server")
	}
	var nonce [12]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		t.Fatal(err)
	}
	schema := "zerohome_notification_load_" + hex.EncodeToString(nonce[:])
	if _, err := control.ExecContext(ctx, `CREATE DATABASE `+schema+` COLLATE utf8mb4_0900_ai_ci`); err != nil {
		t.Fatal("create scratch schema")
	}
	defer func() {
		cleanupCtx, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if _, err := control.ExecContext(cleanupCtx, `DROP DATABASE `+schema); err != nil {
			t.Error("drop scratch schema")
		}
	}()
	cfg.DBName = schema
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal("open scratch schema")
	}
	defer db.Close()
	testNotificationDeliveryMySQL(t, ctx, db)
}

func testNotificationDeliveryMySQL(t *testing.T, ctx context.Context, db *sql.DB) {
	s := Store{DB: db}
	exec := func(statement string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, statement, args...); err != nil {
			t.Fatal(err)
		}
	}
	// Use only the relevant columns of the pinned migrations; there are no
	// user-secret columns in this fixture for the adapter to rely on.
	for _, statement := range []string{
		`CREATE TABLE notification_jobs (id BIGINT PRIMARY KEY, kind VARCHAR(32) NOT NULL,
			device_type VARCHAR(16), device_id INT, message TEXT NOT NULL, photo_key VARCHAR(255), payload JSON,
			state VARCHAR(16) NOT NULL, available_at BIGINT NOT NULL, claimed_by VARCHAR(64), claimed_generation BIGINT)`,
		`CREATE TABLE cams (id INT PRIMARY KEY, owner INT NOT NULL, enabled SMALLINT NOT NULL)`,
		`CREATE TABLE switches LIKE cams`,
		`CREATE TABLE users (id INT PRIMARY KEY, role ENUM('user','admin') NOT NULL, email VARCHAR(255) NOT NULL)`,
		`CREATE TABLE invitations (device_type ENUM('cams','switches','connections'), device_id INT NOT NULL,
			status ENUM('pending','accepted','revoked'), email VARCHAR(255) NOT NULL, recipient_id INT NULL)`,
		`CREATE TABLE motion_events (id BIGINT PRIMARY KEY, cam_id INT NOT NULL, photo_key VARCHAR(255),
			object_type ENUM('person','dog','cat','car') NOT NULL, confidence FLOAT NOT NULL, object_size FLOAT NOT NULL,
			photo_state VARCHAR(16), detected_at BIGINT NOT NULL)`,
		`CREATE TABLE push_settings (user_id INT, device_type ENUM('cams','switches'), device_id INT,
			PRIMARY KEY (user_id, device_type, device_id), enabled SMALLINT NOT NULL DEFAULT 1,
			motion_detection_enabled SMALLINT NOT NULL DEFAULT 1, motion_min_confidence FLOAT NOT NULL DEFAULT .6,
			motion_min_object_size FLOAT NOT NULL DEFAULT .02, motion_detect_person SMALLINT NOT NULL DEFAULT 1,
			motion_detect_dog SMALLINT NOT NULL DEFAULT 1, motion_detect_cat SMALLINT NOT NULL DEFAULT 1,
			motion_detect_car SMALLINT NOT NULL DEFAULT 1, notify_online SMALLINT NOT NULL DEFAULT 1,
			notify_offline SMALLINT NOT NULL DEFAULT 1, notify_state_change SMALLINT NOT NULL DEFAULT 1)`,
		`INSERT INTO cams VALUES (10, 1, 0), (11, 1, 1)`,
		`INSERT INTO switches VALUES (10, 1, 0)`,
		`INSERT INTO users VALUES (1,'user','owner@example.invalid'),(2,'user','direct@example.invalid'),
			(3,'admin','admin@example.invalid'),(4,'user','conn@example.invalid'),(5,'user','match@example.invalid'),(6,'user','wrong@example.invalid')`,
		`INSERT INTO invitations VALUES ('cams',10,'accepted','DIRECT@example.invalid',NULL),
			('connections',10,'accepted','conn@example.invalid',4),('cams',10,'accepted','mátch@example.invalid',5),
			('cams',10,'accepted','wrong@example.invalid',1),('cams',10,'pending','conn@example.invalid',4),('switches',10,'accepted','direct@example.invalid',2)`,
		`INSERT INTO notification_jobs VALUES (1,'manual','cams',10,'synthetic',NULL,NULL,'sending',UNIX_TIMESTAMP()+120,'Node',3),
			(2,'motion','cams',10,'motion fixture','motion/10/event.jpg',NULL,'sending',UNIX_TIMESTAMP()+120,'Node',3),
			(3,'switch','switches',10,'switch fixture',NULL,JSON_OBJECT('filter','notify_state_change'),'sending',UNIX_TIMESTAMP()+120,'Node',3)`,
	} {
		exec(statement)
	}
	claim := func(id int64) NotificationClaim { return NotificationClaim{ID: id, NodeID: "Node", Generation: 3} }
	load := func(id int64, want ...int64) NotificationDeliveryJob {
		t.Helper()
		job, err := s.LoadNotificationJob(ctx, claim(id))
		if err != nil || !slices.Equal(job.RecipientIDs, want) {
			t.Fatalf("job %d IDs = %v; want %v; err = %v", id, job.RecipientIDs, want, err)
		}
		return job
	}
	check := func(id, userID int64, want bool) {
		t.Helper()
		ok, err := s.CheckNotificationRecipient(ctx, claim(id), userID)
		if err != nil || ok != want {
			t.Fatalf("job %d, user %d = %v, %v; want %v", id, userID, ok, err, want)
		}
	}
	for _, c := range []NotificationClaim{{ID: 1, NodeID: "node", Generation: 3}, {ID: 1, NodeID: "Node", Generation: 2}, claim(100)} {
		if job, err := s.LoadNotificationJob(ctx, c); err != ErrNotificationClaimUnavailable || job.Text != "" {
			t.Fatal("wrong owner, generation or job yielded content")
		}
	}
	exec(`UPDATE notification_jobs SET available_at=UNIX_TIMESTAMP() WHERE id=1`)
	if _, err := s.LoadNotificationJob(ctx, claim(1)); err != ErrNotificationClaimUnavailable {
		t.Fatalf("expired claim: %v", err)
	}
	exec(`UPDATE notification_jobs SET state='sent',available_at=UNIX_TIMESTAMP()+120 WHERE id=1`)
	if _, err := s.LoadNotificationJob(ctx, claim(1)); err != ErrNotificationClaimUnavailable {
		t.Fatalf("settled claim: %v", err)
	}
	exec(`UPDATE notification_jobs SET state='sending' WHERE id=1`)
	if job := load(1, 1, 2); job.Text != "synthetic" {
		t.Fatal("job text is missing")
	}
	load(3) // Filtered jobs never use the no-preferences fallback.
	exec(`UPDATE users SET email='changed@example.invalid' WHERE id=2`)
	check(1, 2, false)
	exec(`UPDATE users SET email='direct@example.invalid' WHERE id=2`)
	exec(`INSERT INTO push_settings (user_id,device_type,device_id) VALUES
		(2,'cams',10),(3,'cams',10),(4,'cams',10),(5,'cams',10),(1,'switches',10),(2,'switches',10),(3,'switches',10)`)
	load(1, 2, 3)
	check(1, 1, false)
	exec(`UPDATE push_settings SET enabled=0 WHERE user_id=2 AND device_type='cams'`)
	check(1, 2, false)
	load(1, 3)
	exec(`UPDATE users SET role='user' WHERE id=3`)
	check(1, 3, false)
	exec(`UPDATE users SET role='admin' WHERE id=3`)
	exec(`UPDATE push_settings SET notify_state_change=0 WHERE user_id=2 AND device_type='switches'`)
	load(3, 1, 3)
	exec(`UPDATE push_settings SET notify_online=0 WHERE user_id=1 AND device_type='switches'`)
	exec(`UPDATE push_settings SET notify_offline=0 WHERE user_id=3 AND device_type='switches'`)
	for filter, want := range map[string][]int64{"notify_online": {2, 3}, "notify_offline": {1, 2}, "unknown": nil} {
		exec(`UPDATE notification_jobs SET payload=JSON_OBJECT('filter',?) WHERE id=3`, filter)
		load(3, want...)
	}
	exec(`UPDATE notification_jobs SET payload=JSON_OBJECT('filter','notify_state_change','delivered',JSON_ARRAY(1)) WHERE id=3`)
	load(3, 3)
	check(3, 1, false)
	check(3, 3, true)
	exec(`DELETE FROM switches WHERE id=10`)
	check(3, 3, false)
	load(3)

	const motionPayload = `{"object_type":"person","user_ids":[5,4,3,3,2,true,"99"],"delivered":[5,true,"3"],"photo_jpeg_b64":"YWJj"}`
	exec(`UPDATE push_settings SET enabled=1, motion_detect_person=0 WHERE device_type='cams' AND user_id=2`)
	exec(`UPDATE notification_jobs SET payload=? WHERE id=2`, motionPayload)
	exec(`INSERT INTO motion_events VALUES (1,10,'motion/10/event.jpg','person',.4,.01,'failed',UNIX_TIMESTAMP()),
		(2,10,'motion/10/event.jpg','car',.6,.02,'uploading',UNIX_TIMESTAMP()),
		(3,11,'motion/10/event.jpg','cat',.1,.005,'ready',UNIX_TIMESTAMP())`)
	motion := load(2, 2, 3)
	if string(motion.Photo) != "abc" || motion.PhotoKey == "" || !slices.Equal(motion.DeliveredIDs, []int64{5}) {
		t.Fatal("motion snapshot did not include permitted inline photo and progress")
	}
	exec(`UPDATE push_settings SET motion_min_confidence=.7 WHERE user_id=2 AND device_type='cams'`)
	check(2, 2, false)
	exec(`UPDATE push_settings SET motion_min_object_size=.03 WHERE user_id=3 AND device_type='cams'`)
	check(2, 3, false)
	exec(`UPDATE push_settings SET motion_min_object_size=.01 WHERE user_id=3 AND device_type='cams'`)
	check(2, 3, true)
	exec(`UPDATE notification_jobs SET payload=JSON_REMOVE(payload,'$.photo_jpeg_b64') WHERE id=2`)
	if _, err := s.LoadNotificationJob(ctx, claim(2)); err != ErrNotificationPhotoPending {
		t.Fatalf("uploading photo: %v", err)
	}
	exec(`UPDATE motion_events SET photo_state='ready' WHERE id=2`)
	if motion := load(2, 3); motion.PhotoKey == "" || len(motion.Photo) != 0 {
		t.Fatal("ready local photo reference is missing")
	}
	exec(`UPDATE notification_jobs SET payload=? WHERE id=2`, motionPayload)
	exec(`DELETE FROM motion_events WHERE cam_id=10`)
	if motion := load(2, 3); motion.PhotoKey != "" || len(motion.Photo) != 0 {
		t.Fatal("deleted event or event on a different camera yielded a photo")
	}
	exec(`DELETE FROM users WHERE id=3`)
	check(2, 3, false)
	load(2)

	exec(`DROP TABLE push_settings`)
	if _, err := s.LoadNotificationJob(ctx, claim(1)); err != ErrNotificationLoadDB {
		t.Fatalf("unredacted DB failure: %v", err)
	}
}
