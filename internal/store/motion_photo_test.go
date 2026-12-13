package store

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
)

func TestMotionPhotoReferenceRequiresPrincipalAndDatabase(t *testing.T) {
	s := Store{}
	for _, tc := range []struct {
		p    Principal
		want error
	}{
		{Principal{Role: "admin"}, ErrForbidden},
		{Principal{UserID: 1}, ErrNoDB},
	} {
		ref, err := s.ReadMotionPhotoReference(context.Background(), tc.p, 1)
		if !errors.Is(err, tc.want) || ref != (MotionPhotoReference{}) {
			t.Fatalf("photo ref = %+v, %v; want empty reference and %v", ref, err, tc.want)
		}
	}
}

func TestMotionPhotoReferenceNotJSON(t *testing.T) {
	ref := MotionPhotoReference{CameraID: 3, Filename: "test.jpg", Key: "motion/3/private.jpg"}
	data, err := json.Marshal(ref)
	if err != nil || string(data) != "{}" {
		t.Fatalf("serialized storage reference: %s (%v)", data, err)
	}
}
