package worker

import (
	"errors"
	"testing"
)

func TestPermanentError(t *testing.T) {
	base := errors.New("bad payload")
	if IsPermanent(base) {
		t.Fatal("plain error must be transient")
	}
	wrapped := Permanent(base)
	if !IsPermanent(wrapped) {
		t.Fatal("Permanent() must mark the error")
	}
	if !errors.Is(wrapped, base) {
		t.Fatal("Permanent() must keep the original error")
	}
	if Permanent(nil) != nil {
		t.Fatal("Permanent(nil) must be nil")
	}
}
