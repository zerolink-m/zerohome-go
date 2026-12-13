package ocr

import (
	"context"
	"image"

	"github.com/zerolink-m/zerohome-go/internal/motion"
)

// A full 4K car box still fits after dropping the top 66 percent.
const maxCropPixels = 4 << 20

func prepare(ctx context.Context, f motion.Frame, b motion.Box) (*image.Gray, error) {
	// Validate by division/subtraction before multiplying dimensions or
	// adding coordinates. Never silently reinterpret a partial or padded frame.
	n := int64(len(f.Pixels))
	if f.Width <= 0 || f.Height <= 0 || f.Width > n/3/f.Height || f.Width*f.Height*3 != n ||
		b.X < 0 || b.Y < 0 || b.Width <= 0 || b.Height <= 0 ||
		b.X > f.Width-b.Width || b.Y > f.Height-b.Height {
		return nil, ErrInvalidCrop
	}
	skip := b.Height/100*66 + b.Height%100*66/100
	h := b.Height - skip
	if b.Width > maxCropPixels/h {
		return nil, ErrInvalidCrop
	}
	crop := image.NewGray(image.Rect(0, 0, int(b.Width), int(h)))
	var histogram [256]int64
	for y := int64(0); y < h; y++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		offset := ((b.Y+skip+y)*f.Width + b.X) * 3
		row := f.Pixels[offset : offset+3*b.Width]
		for x := 0; x < len(row); x += 3 {
			// OpenCV BGR to grayscale, rounded fixed-point BT.601.
			gray := (3735*int(row[x]) + 19235*int(row[x+1]) + 9798*int(row[x+2]) + 16384) >> 15
			histogram[gray]++
			crop.Pix[int(y)*crop.Stride+x/3] = byte(gray)
		}
	}
	t := otsu(histogram)
	for i, v := range crop.Pix {
		if v > t {
			crop.Pix[i] = 255
		} else {
			crop.Pix[i] = 0
		}
	}
	return crop, nil
}

// Otsu's threshold maximizes the variance between two nonempty classes.
func otsu(hist [256]int64) byte {
	var count, sum, left, leftSum int64
	for i, n := range hist {
		count += n
		sum += int64(i) * n
	}
	var best float64
	var threshold byte
	for i, n := range hist {
		left += n
		leftSum += int64(i) * n
		if n == 0 || left == count {
			continue
		}
		delta := float64(leftSum*count - sum*left)
		variance := delta * delta / float64(left*(count-left))
		if variance > best {
			threshold, best = byte(i), variance
		}
	}
	return threshold
}
