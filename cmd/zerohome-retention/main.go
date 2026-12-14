// Command zerohome-retention previews expired clips. It never removes files.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"os/signal"
	"strconv"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/recording"
)

type preview struct {
	CameraID       int64                `json:"camera_id"`
	Before         time.Time            `json:"before"`
	CandidateBytes int64                `json:"candidate_bytes"`
	Candidates     []recording.Metadata `json:"candidates"`
}

func run(ctx context.Context, args []string, out, diag io.Writer, now time.Time) error {
	flags := flag.NewFlagSet("zerohome-retention", flag.ContinueOnError)
	flags.SetOutput(diag)
	root := flags.String("root", "", "trusted absolute recording root")
	var id int64
	flags.Func("camera", "positive decimal camera ID without leading zeros", func(raw string) error {
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || n <= 0 || strconv.FormatInt(n, 10) != raw || id != 0 {
			return errors.New("expected one canonical positive decimal camera ID")
		}
		id = n
		return nil
	})
	age := flags.Duration("max-age", 0, "retention duration, e.g. 720h")
	idle := flags.Bool("no-active", false, "confirm no active recordings for this camera")
	var active []string
	flags.Func("active", "active recording ID; repeat for every active clip", func(value string) error {
		if len(active) >= 1024 {
			return recording.ErrRetentionLimit
		}
		active = append(active, value)
		return nil
	})
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *root == "" || id <= 0 || *age <= 0 || *idle == (len(active) > 0) {
		return errors.New("require -root, -camera, -max-age and either -no-active or a complete list of -active IDs")
	}
	if *idle {
		active = []string{}
	}
	rows, err := recording.RetentionCandidates(ctx, *root, id, recording.RetentionPolicy{AsOf: now, MaxAge: *age, ActiveIDs: active})
	if err != nil {
		return fmt.Errorf("preview failed: %w", err)
	}
	result := preview{CameraID: id, Before: now.UTC().Add(-*age), Candidates: rows}
	for _, row := range rows {
		if row.SizeBytes > math.MaxInt64-result.CandidateBytes {
			return recording.ErrRetentionLimit
		}
		result.CandidateBytes += row.SizeBytes
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(result)
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	if err := run(ctx, os.Args[1:], os.Stdout, os.Stderr, time.Now()); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
