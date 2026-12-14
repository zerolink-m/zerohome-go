package motion

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/zerolink-m/zerohome-go/internal/motion"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

func TestLivePreferencesMySQL(t *testing.T) {
	db, exec := privateMotionMySQL(t)
	s := store.Store{DB: db}
	cfg := LiveConfig{LoadPreferences: s.LoadMotionPreferences}
	check := func(want ...motion.Preference) {
		t.Helper()
		got, err := cfg.LoadPreferences(t.Context(), 7)
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("preferences=%+v err=%v want=%+v", got, err, want)
		}
	}
	exec(`UPDATE push_settings SET enabled=0, motion_min_confidence=.75, motion_min_object_size=.125,
 motion_detect_dog=0, motion_detect_car=0, motion_license_plate_ocr=0 WHERE user_id=1`)
	owner := motion.Preference{Person: true, Cat: true, MinConfidence: .75, MinObjectSize: .125}
	check(owner)
	exec(`INSERT INTO users (id,name,surname,email,password,updated_at,added_at,role) VALUES
 (2,'A','B','guest@example.test','',1,1,'user'),(3,'A','B','admin@example.test','',1,1,'admin'),
 (4,'A','B','other@example.test','',1,1,'user')`)
	exec(`INSERT INTO push_settings (user_id,device_type,device_id,motion_detection_enabled,created_at,updated_at,
 motion_min_confidence,motion_min_object_size,motion_detect_person,motion_detect_cat) VALUES
 (2,'cams',7,1,1,1,.5,.25,0,0),(3,'cams',7,1,1,1,.5,.25,0,0),(4,'cams',7,1,1,1,.5,.25,0,0),
 (1,'switches',7,1,1,1,.5,.25,0,0),(1,'cams',8,1,1,1,.5,.25,0,0)`)
	guest := motion.Preference{Dog: true, Car: true, PlateOCR: true, MinConfidence: .5, MinObjectSize: .25}
	check(owner, guest) // administrator
	exec(`UPDATE push_settings SET motion_detection_enabled=0 WHERE user_id IN (1,3)`)
	exec(`INSERT INTO invitations (email,invited_by,status,device_type,device_id,invited_at,recipient_id) VALUES
 ('guest@example.test',1,'accepted','connections',7,1,2),('GUEST@example.test',1,'accepted','cams',7,1,4)`)
	check() // matching email with wrong ID, matching ID with wrong email, connection-only grant
	exec(`UPDATE invitations SET recipient_id=NULL WHERE device_type='cams'`)
	check(guest) // legacy email-only invitation
	exec(`UPDATE invitations SET recipient_id=2 WHERE device_type='cams'`)
	check(guest)
	event := store.MotionDetection{DetectedAt: 123456, ObjectType: "car", Confidence: .5, ObjectSize: .25, X: 10, Y: 10, Width: 100, Height: 100, LicensePlate: "TEST123"}
	persist := func(want bool) {
		t.Helper()
		out, err := s.PersistMotionDetection(t.Context(), 7, event)
		if err != nil || (out.EventID > 0) != want {
			t.Fatalf("write=%+v err=%v want=%v", out, err, want)
		}
	}
	persist(true)
	exec(`UPDATE invitations SET status='pending' WHERE device_type='cams'`)
	persist(false) // revocation between refresh and commit
	check()
	exec(`UPDATE invitations SET status='accepted' WHERE device_type='cams'`)
	exec(`UPDATE push_settings SET motion_min_confidence=-1 WHERE user_id=2`)
	check()
	exec(`UPDATE push_settings SET motion_min_confidence=.5,motion_min_object_size=1.1 WHERE user_id=2`)
	check()
	exec(`UPDATE push_settings SET motion_min_object_size=.25 WHERE user_id=2`)
	check(guest)
	exec(`UPDATE cams SET enabled=0`)
	check()
	exec(`UPDATE cams SET enabled=1,motion_paused=1`)
	check()
	exec(`UPDATE cams SET motion_paused=0`)
	exec(`UPDATE users SET motion_detection_allowed=0 WHERE id=1`)
	check()
	exec(`UPDATE users SET motion_detection_allowed=1 WHERE id=1`)
	check(guest)
	exec(`INSERT INTO connections (id,uid,provider,name,meta,added_at,updated_at) VALUES (7,1,'fixture','fixture','{}',1,1)`)
	exec(`INSERT INTO connection_resources (id,connection_id,external_id,resource_type,name,capabilities,attributes,first_seen_at,last_seen_at)
 VALUES (9,7,'test','camera','fixture','{}','{}',1,1)`)
	exec(`UPDATE cams SET connection_resource_id=9`)
	check()
	if got, err := cfg.LoadPreferences(t.Context(), 8); err != nil || len(got) != 0 {
		t.Fatalf("missing camera: %+v %v", got, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := cfg.LoadPreferences(ctx, 7); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel: %v", err)
	}
}
