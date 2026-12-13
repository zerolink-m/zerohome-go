package recording

import (
	"context"
	"strconv"
)

type Totals struct {
	Count int64
	Bytes int64
}

// Aggregate scans only assigned numeric camera directories. The budget covers
// all entries (not just matches) across all cameras. Never return partial sums.
func Aggregate(ctx context.Context, root string, cameraIDs []int64) (Totals, error) {
	if err := ctx.Err(); err != nil {
		return Totals{}, err
	}
	path, err := scopedPath(root, root)
	if err != nil {
		return Totals{}, err
	}
	d, err := openDirectory(path)
	if err != nil {
		return Totals{}, err
	}
	defer d.close()
	scan := statsScan{remaining: 100_000}
	for _, id := range cameraIDs {
		if err := ctx.Err(); err != nil {
			return Totals{}, err
		}
		if id <= 0 {
			return Totals{}, ErrDirectory
		}
		if err := scan.child(ctx, d, strconv.FormatInt(id, 10), 0); err != nil {
			return Totals{}, err
		}
	}
	return scan.totals, nil
}

type statsScan struct {
	totals    Totals
	remaining int
}
