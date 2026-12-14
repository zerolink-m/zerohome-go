package store

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/cursedapi-go/filtering"
	"github.com/zerolink-m/zerohome-go/internal/listquery"
)

func TestInvitationListSQL(t *testing.T) {
	q := RuntimeQuery{
		Sort: []filtering.SortTerm{{Field: "added_at", Desc: true}, {Field: "updated_at"}},
		Search: []listquery.SearchTerm{
			{Field: "invited_by", Method: "exactly", Value: " +١_٢ "},
			{Field: "email", Method: "include", Value: `x%_=' OR 1=1 --`},
			{Field: "updated_at", Method: "exclude", Value: `0`},
		},
	}
	search, order, args, err := invitationListSQL(q)
	if err != nil || search != ` AND i.invited_by = ? AND CAST(i.email AS CHAR) LIKE ? ESCAPE '=' AND CAST(i.responded_at AS CHAR) NOT LIKE ? ESCAPE '='` ||
		order != ` ORDER BY i.invited_at DESC, i.responded_at ASC` || !reflect.DeepEqual(args, []any{int64(12), `%x=%=_==' OR 1==1 --%`, `%0%`}) {
		t.Fatalf("query = %q %q %v (%v)", search, order, args, err)
	}
	for _, field := range []string{"recipient_id", "invited_at", "id; DELETE FROM invitations"} {
		if _, _, _, err := invitationListSQL(RuntimeQuery{Sort: []filtering.SortTerm{{Field: field}}}); !errors.Is(err, ErrInvalidSort) {
			t.Errorf("unexpected sort field %q: %v", field, err)
		}
		if _, _, _, err := invitationListSQL(RuntimeQuery{Search: []listquery.SearchTerm{{Field: field, Method: "include", Value: "1"}}}); !errors.Is(err, ErrInvalidSearch) {
			t.Errorf("unexpected search field %q: %v", field, err)
		}
	}
	for _, value := range []string{"+_1", "1__0", "1_", "1.0", "0 OR 1=1", "1\x1c", strings.Repeat("1", 4301)} {
		if _, _, _, err := invitationListSQL(RuntimeQuery{Search: []listquery.SearchTerm{{Field: "device_id", Method: "equals", Value: value}}}); !errors.Is(err, ErrInvalidSearch) {
			t.Errorf("invalid integer %q: %v", value, err)
		}
	}
	if search, _, args, err := invitationListSQL(RuntimeQuery{Search: []listquery.SearchTerm{{Field: "id", Method: "equals", Value: "9999999999999999999999"}}}); err != nil || search != " AND 1 = 0" || len(args) != 0 {
		t.Errorf("out of range integer = %q, %v, %v", search, args, err)
	}
	if _, err := (Store{}).GetInvitations(context.Background(), Principal{Role: "admin"}, []int64{1}); !errors.Is(err, ErrForbidden) {
		t.Errorf("invalid principal: %v", err)
	}
	if _, err := (Store{}).GetInvitations(context.Background(), Principal{UserID: 1}, make([]int64, MaxInvitationBulk+1)); !errors.Is(err, ErrInvalidPage) {
		t.Errorf("store bulk limit: %v", err)
	}
}

func TestInvitationRecipientUnicode(t *testing.T) {
	for source, want := range map[string]string{
		"İ@EXAMPLE.TEST":    "i̇@example.test",
		"ΟΣ@EXAMPLE.TEST":   "ος@example.test",
		"Σ@EXAMPLE.TEST":    "σ@example.test",
		"ΑΣ’Α@EXAMPLE.TEST": "ασ’α@example.test",
	} {
		if got := invitationLowerEmail(source); got != want {
			t.Errorf("lower %q = %q, want %q", source, got, want)
		}
	}
}

// Only temporary tables on a dedicated local test connection; no application
// tables are read from or modified.
func TestInvitationReadMySQL(t *testing.T) {
	dsn := os.Getenv("ZEROHOME_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set ZEROHOME_TEST_MYSQL_DSN to run against disposable MySQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	testInvitationReadMySQL(t, ctx, db)
}

func testInvitationReadMySQL(t *testing.T, ctx context.Context, db *sql.DB) {
	db.SetMaxOpenConns(1)
	for _, stmt := range []string{
		`CREATE TEMPORARY TABLE users (id INT PRIMARY KEY, email VARCHAR(255) NOT NULL) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci`,
		`CREATE TEMPORARY TABLE connections (id INT PRIMARY KEY, uid INT NOT NULL, enabled SMALLINT NOT NULL)`,
		`CREATE TEMPORARY TABLE invitations (
			id INT PRIMARY KEY, device_type ENUM('cams','switches','connections') NOT NULL, device_id INT NOT NULL,
			email VARCHAR(255) NOT NULL, invited_by INT NOT NULL, recipient_id INT, status ENUM('pending','accepted') NOT NULL,
			invited_at BIGINT NOT NULL, responded_at BIGINT) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci`,
		`INSERT INTO users VALUES (1,'Guest@example.test'),(2,'sender@example.test'),(3,'admin@example.test'),(4,'i@example.test')`,
		`INSERT INTO connections VALUES (42,1,0),(44,2,1)`,
		`INSERT INTO invitations VALUES
			(1,'cams',42,'someone@example.test',1,2,'pending',11,NULL),
			(2,'switches',42,'old@example.test',2,1,'accepted',12,32),
			(3,'cams',42,'GUEST@EXAMPLE.TEST',2,NULL,'pending',13,NULL),
			(4,'connections',42,'someone@example.test',2,2,'pending',14,NULL),
			(5,'cams',42,'guest@example.test',2,2,'pending',15,NULL),
			(6,'switches',42,'guést@example.test',2,NULL,'pending',16,NULL),
			(7,'switches',42,'guest@example.test',2,2,'pending',17,NULL),
			(8,'connections',43,'guest@example.test',2,2,'pending',18,NULL),
			(9,'connections',44,'old@example.test',2,1,'pending',19,NULL),
			(10,'cams',42,'admin@example.test',2,3,'pending',20,NULL),
			(11,'cams',42,'İ@example.test',2,NULL,'pending',21,NULL),
			(12,'cams',42,'guest@example.test ',2,NULL,'pending',22,NULL),
			(13,'cams',42,'GUEST@EXAMPLE.TEST',2,NULL,'accepted',23,30),
			(14,'cams',42,'guest%_test@example.test',1,NULL,'pending',24,NULL)`,
	} {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	s := Store{DB: db}
	guest := Principal{UserID: 1, Role: "user"}
	admin := Principal{UserID: 3, Role: "admin"}
	idSort := []filtering.SortTerm{{Field: "id", Desc: true}}
	idsOf := func(rows []Invitation) []int64 {
		ids := make([]int64, 0, len(rows))
		for _, row := range rows {
			ids = append(ids, row.ID)
		}
		return ids
	}
	for _, tc := range []struct {
		p       Principal
		pending bool
		ids     []int64
	}{
		{guest, false, []int64{14, 13, 9, 4, 3, 2, 1}},
		{guest, true, []int64{9, 3}},
		{admin, false, []int64{14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1}},
		{admin, true, []int64{10}},
	} {
		rows, total, err := s.ListInvitations(ctx, tc.p, RuntimeQuery{Limit: 25, Sort: idSort}, tc.pending)
		if err != nil || total != len(tc.ids) || !slices.Equal(idsOf(rows), tc.ids) {
			t.Fatalf("list for principal %+v pending %v: got %v/%d, %v; want %v", tc.p, tc.pending, idsOf(rows), total, err, tc.ids)
		}
	}
	rows, err := s.GetInvitations(ctx, guest, []int64{4, 2, 1, 3, 9})
	if err != nil || !slices.Equal(idsOf(rows), []int64{4, 2, 1, 3, 9}) || rows[1].UpdatedAt == nil || *rows[1].UpdatedAt != 32 || rows[0].UpdatedAt != nil || rows[2].AddedAt != 11 {
		t.Fatalf("ordered bulk or timestamps: %v %v", rows, err)
	}
	for _, hidden := range []int64{5, 6, 7, 8, 10, 12, 1000} {
		if got, err := s.GetInvitations(ctx, guest, []int64{2, hidden}); got != nil || !errors.Is(err, ErrInvitationNotFound) {
			t.Errorf("bulk partially disclosed with %d: %v, %v", hidden, got, err)
		}
	}
	if _, err := s.GetInvitations(ctx, Principal{UserID: 4}, []int64{11}); !errors.Is(err, ErrInvitationNotFound) {
		t.Errorf("dotted-I should not match i: %v", err)
	}
	if got, err := s.GetInvitations(ctx, admin, []int64{11, 5, 8}); !slices.Equal(idsOf(got), []int64{11, 5, 8}) || err != nil {
		t.Errorf("admin bulk: %v, %v", got, err)
	}
	q := RuntimeQuery{Limit: 1, Offset: 1, Sort: []filtering.SortTerm{{Field: "added_at", Desc: true}},
		Search: []listquery.SearchTerm{{Field: "email", Method: "starts", Value: "guest"}, {Field: "device_id", Method: "equals", Value: "42"}}}
	rows, total, err := s.ListInvitations(ctx, guest, q, false)
	if err != nil || total != 3 || !slices.Equal(idsOf(rows), []int64{13}) {
		t.Fatalf("scoped filtered page: %v/%d, %v", idsOf(rows), total, err)
	}
	q.Search[0].Value = "guest%_"
	rows, total, err = s.ListInvitations(ctx, guest, q, false)
	if err != nil || total != 1 || rows == nil || len(rows) != 0 {
		t.Fatalf("empty scoped filtered page with literal wildcards: %v/%d, %v", idsOf(rows), total, err)
	}
	// The same pending invitations become visible when bound to the caller,
	// even if the invitation email subsequently goes stale.
	mysqlExec(t, db, `UPDATE invitations SET recipient_id=1, email='old@example.test' WHERE id IN (5,7,8)`)
	rows, total, err = s.ListInvitations(ctx, guest, RuntimeQuery{Limit: 25, Sort: idSort}, true)
	if err != nil || total != 5 || !slices.Equal(idsOf(rows), []int64{9, 8, 7, 5, 3}) {
		t.Fatalf("bound pending invitations: %v/%d, %v", idsOf(rows), total, err)
	}
	if got, err := s.GetInvitations(ctx, guest, []int64{5, 7, 8}); err != nil || !slices.Equal(idsOf(got), []int64{5, 7, 8}) {
		t.Fatalf("bound invitations: %v, %v", idsOf(got), err)
	}
	missing := Principal{UserID: 99, Role: "admin"}
	if _, _, err := s.ListInvitations(ctx, missing, RuntimeQuery{Limit: 25}, false); !errors.Is(err, ErrUserNotFound) {
		t.Errorf("missing list principal: %v", err)
	}
	if _, err := s.GetInvitations(ctx, missing, []int64{1}); !errors.Is(err, ErrUserNotFound) {
		t.Errorf("missing item principal: %v", err)
	}
	if _, err := s.GetInvitations(ctx, missing, []int64{99, 1}); !errors.Is(err, ErrInvitationNotFound) {
		t.Errorf("missing item before missing principal: %v", err)
	}
}
