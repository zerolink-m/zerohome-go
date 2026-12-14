package store

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"strings"
	"unicode"

	"github.com/zerolink-m/zerohome-go/internal/listquery"
)

const (
	ErrInvitationNotFound Error = "invitation not found"
	MaxInvitationBulk           = 100
)

// InvitationSearchIntegerError reports an invalid numeric equality operand.
type InvitationSearchIntegerError string

func (InvitationSearchIntegerError) Error() string {
	return "invalid invitation integer search operand"
}

func (InvitationSearchIntegerError) Unwrap() error { return ErrInvalidSearch }

// Invitation is the public read view. recipient_id is only used for authorization.
type Invitation struct {
	ID         int64  `json:"id"`
	DeviceType string `json:"device_type"`
	DeviceID   int64  `json:"device_id"`
	Email      string `json:"email"`
	InvitedBy  int64  `json:"invited_by"`
	Status     string `json:"status"`
	AddedAt    int64  `json:"added_at"`
	UpdatedAt  *int64 `json:"updated_at"`
}

// Direct device grants require current email equality even for a bound account.
// Only legacy NULL grants may rely on email alone; guardDirectGrantEmail
// prevents account writes from transferring those grants. Connections use ID only.
const directRecipientMatch = `(i.recipient_id IS NULL OR i.recipient_id = u.id) AND CAST(LOWER(u.email) AS BINARY) = CAST(LOWER(i.email) AS BINARY)`

const invitationProjection = `SELECT i.id, i.device_type, i.device_id, i.email, i.invited_by, i.status, i.invited_at, i.responded_at`
const invitationFrom = ` FROM invitations AS i WHERE `
const invitationOwned = `i.device_type = 'connections' AND EXISTS (SELECT 1 FROM connections AS c WHERE c.id = i.device_id AND c.uid = ?)`

func selectInvitationUser(ctx context.Context, tx *sql.Tx, uid int64) (string, error) {
	var email string
	err := tx.QueryRowContext(ctx, `SELECT email FROM users WHERE id = ?`, uid).Scan(&email)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrUserNotFound
	}
	return email, err
}

func invitationVisibility(p Principal, pending bool, email string) (string, []any) {
	// Use byte equality to avoid MySQL's accent-insensitive email collation
	// granting access to a different address. A bound recipient never falls
	// back to email, even after the address is changed or reused.
	const recipient = `(i.recipient_id = ? OR (i.recipient_id IS NULL AND CAST(LOWER(i.email) AS BINARY) = ?))`
	if pending {
		return `i.status = 'pending' AND ` + recipient, []any{p.UserID, []byte(invitationLowerEmail(email))}
	}
	if p.Role == "admin" {
		return `1 = 1`, nil
	}
	return `(i.invited_by = ? OR ` + recipient + ` OR (` + invitationOwned + `))`,
		[]any{p.UserID, p.UserID, []byte(invitationLowerEmail(email)), p.UserID}
}

func (s Store) ListInvitations(ctx context.Context, p Principal, q RuntimeQuery, pending bool) ([]Invitation, int, error) {
	if p.UserID <= 0 {
		return nil, 0, ErrForbidden
	}
	if q.Limit < 1 || q.Limit > listquery.MaxLimit || q.Offset < 0 {
		return nil, 0, ErrInvalidPage
	}
	search, order, searchArgs, err := invitationListSQL(q)
	if err != nil {
		return nil, 0, err
	}
	if s.DB == nil {
		return nil, 0, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, 0, err
	}
	defer tx.Rollback()
	email, err := selectInvitationUser(ctx, tx, p.UserID)
	if err != nil {
		return nil, 0, err
	}
	visible, visibleArgs := invitationVisibility(p, pending, email)
	where := invitationFrom + visible + search
	args := append(visibleArgs, searchArgs...)
	var total int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*)`+where, args...).Scan(&total); err != nil {
		return nil, 0, err
	}
	out := []Invitation{}
	if q.Offset < total {
		rows, err := tx.QueryContext(ctx, invitationProjection+where+order+` LIMIT ? OFFSET ?`, append(args, q.Limit, q.Offset)...)
		if err != nil {
			return nil, 0, err
		}
		defer rows.Close()
		for rows.Next() {
			var i Invitation
			if err := rows.Scan(i.destinations()...); err != nil {
				return nil, 0, err
			}
			out = append(out, i)
		}
		if err := rows.Err(); err != nil {
			return nil, 0, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, 0, err
	}
	return out, total, nil
}

func (s Store) GetInvitations(ctx context.Context, p Principal, ids []int64) ([]Invitation, error) {
	if p.UserID <= 0 {
		return nil, ErrForbidden
	}
	if len(ids) == 0 || len(ids) > MaxInvitationBulk {
		return nil, ErrInvalidPage
	}
	if s.DB == nil {
		return nil, ErrNoDB
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	rows, err := selectInvitationsByID(ctx, tx, p.UserID, ids)
	if err != nil {
		return nil, err
	}
	// The Python helper checks that the invitation exists before looking up
	// the principal. Check the first item before looking up the user once.
	if _, ok := rows[ids[0]]; !ok {
		return nil, ErrInvitationNotFound
	}
	email, err := selectInvitationUser(ctx, tx, p.UserID)
	if err != nil {
		return nil, err
	}
	email = invitationLowerEmail(email)
	out := make([]Invitation, 0, len(ids))
	for _, id := range ids {
		row, ok := rows[id]
		if !ok || (p.Role != "admin" && row.InvitedBy != p.UserID && !row.owned && !row.isRecipient(p.UserID, email)) {
			return nil, ErrInvitationNotFound
		}
		out = append(out, row.Invitation)
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return out, nil
}

type invitationCandidate struct {
	Invitation
	recipient sql.NullInt64
	owned     bool
}

func (i invitationCandidate) isRecipient(uid int64, lowerEmail string) bool {
	if i.recipient.Valid {
		return i.recipient.Int64 == uid
	}
	// Item routes use Python str.lower on both sides, unlike list queries,
	// which apply SQL LOWER to the column and compare the resulting bytes.
	return invitationLowerEmail(i.Email) == lowerEmail
}

func (i *Invitation) destinations() []any {
	return []any{&i.ID, &i.DeviceType, &i.DeviceID, &i.Email, &i.InvitedBy, &i.Status, &i.AddedAt, &i.UpdatedAt}
}

func selectInvitationsByID(ctx context.Context, tx *sql.Tx, uid int64, ids []int64) (map[int64]invitationCandidate, error) {
	args := make([]any, 1, len(ids)+1)
	args[0] = uid
	for _, id := range ids {
		args = append(args, id)
	}
	placeholders := "?" + strings.Repeat(", ?", len(ids)-1)
	rows, err := tx.QueryContext(ctx, invitationProjection+`, i.recipient_id, (`+invitationOwned+`)`+
		invitationFrom+`i.id IN (`+placeholders+`)`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[int64]invitationCandidate, len(ids))
	for rows.Next() {
		var i invitationCandidate
		if err := rows.Scan(append(i.destinations(), &i.recipient, &i.owned)...); err != nil {
			return nil, err
		}
		out[i.ID] = i
	}
	return out, rows.Err()
}

func invitationColumn(field string) (column string, numeric bool) {
	switch field {
	case "id", "device_id", "invited_by":
		return "i." + field, true
	case "device_type", "email", "status":
		return "i." + field, false
	case "added_at":
		return "i.invited_at", true
	case "updated_at":
		return "i.responded_at", true
	default:
		return "", false
	}
}

func invitationListSQL(q RuntimeQuery) (search, order string, args []any, err error) {
	var ordering []string
	for _, term := range q.Sort {
		column, _ := invitationColumn(term.Field)
		if column == "" {
			return "", "", nil, ErrInvalidSort
		}
		direction := " ASC"
		if term.Desc {
			direction = " DESC"
		}
		ordering = append(ordering, column+direction)
	}
	if len(ordering) != 0 {
		order = " ORDER BY " + strings.Join(ordering, ", ")
	}
	for _, term := range q.Search {
		column, numeric := invitationColumn(term.Field)
		if column == "" || term.Value == "" {
			return "", "", nil, ErrInvalidSearch
		}
		var predicate string
		var operand any = term.Value
		switch term.Method {
		case "equals", "exactly":
			if numeric {
				value, err := invitationSearchInteger(term.Value)
				if errors.Is(err, strconv.ErrRange) {
					// Out of range for even a BIGINT: cannot match a stored row.
					search += " AND 1 = 0"
					continue
				}
				if err != nil {
					return "", "", nil, InvitationSearchIntegerError(term.Value)
				}
				operand = value
			}
			predicate = column + " = ?"
		case "include", "starts", "ends", "exclude":
			// Python casts every LIKE operand to text, including enum columns.
			predicate, operand = sessionLike(column, true, term.Method, term.Value)
		default:
			return "", "", nil, ErrInvalidSearch
		}
		search += " AND " + predicate
		args = append(args, operand)
	}
	return search, order, args, nil
}

// invitationSearchInteger matches Python int's syntax: optional sign and
// surrounding space, Unicode decimal digits, and underscores between digits.
func invitationSearchInteger(raw string) (int64, error) {
	value := strings.TrimSpace(raw)
	var normalized strings.Builder
	if strings.HasPrefix(value, "+") || strings.HasPrefix(value, "-") {
		normalized.WriteByte(value[0])
		value = value[1:]
	}
	digits := 0
	needDigit := true
	for _, r := range value {
		if r == '_' && !needDigit {
			needDigit = true
			continue
		}
		digit := invitationDecimalDigit(r)
		if digit == 0 || digits == 4300 {
			return 0, strconv.ErrSyntax
		}
		normalized.WriteByte(digit)
		digits++
		needDigit = false
	}
	if needDigit {
		return 0, strconv.ErrSyntax
	}
	return strconv.ParseInt(normalized.String(), 10, 64)
}

func invitationDecimalDigit(r rune) byte {
	if '0' <= r && r <= '9' {
		return byte(r)
	}
	for _, interval := range unicode.Digit.R16 {
		if d := r - rune(interval.Lo); d >= 0 && r <= rune(interval.Hi) && d%rune(interval.Stride) == 0 {
			return '0' + byte(d/rune(interval.Stride)%10)
		}
	}
	for _, interval := range unicode.Digit.R32 {
		if d := r - rune(interval.Lo); d >= 0 && r <= rune(interval.Hi) && d%rune(interval.Stride) == 0 {
			return '0' + byte(d/rune(interval.Stride)%10)
		}
	}
	return 0
}

func invitationLowerEmail(email string) string {
	if !strings.ContainsAny(email, "İΣ") {
		return strings.ToLower(email)
	}
	// Python lower uses full Unicode lowercase mapping, not case folding.
	// Dotted I expands to two code points and capital sigma uses context.
	var lower strings.Builder
	runes := []rune(email)
	precedingCased := false
	cased := func(r rune) bool {
		return unicode.Is(unicode.L, r) && (unicode.IsUpper(r) || unicode.IsLower(r) || unicode.IsTitle(r)) ||
			unicode.Is(unicode.Other_Uppercase, r) || unicode.Is(unicode.Other_Lowercase, r)
	}
	ignorable := func(r rune) bool {
		return unicode.IsOneOf([]*unicode.RangeTable{unicode.Mn, unicode.Me, unicode.Cf, unicode.Lm, unicode.Sk}, r) ||
			strings.ContainsRune("'.:··՟״‘’․‧︓﹒﹕＇．：", r)
	}
	for i, r := range runes {
		switch r {
		case 'İ':
			lower.WriteString("i̇")
		case 'Σ':
			followingCased := false
			if precedingCased {
				for _, next := range runes[i+1:] {
					if !ignorable(next) {
						followingCased = cased(next)
						break
					}
				}
			}
			if precedingCased && !followingCased {
				lower.WriteRune('ς')
			} else {
				lower.WriteRune('σ')
			}
		default:
			lower.WriteRune(unicode.ToLower(r))
		}
		if !ignorable(r) {
			precedingCased = cased(r)
		}
	}
	return lower.String()
}
