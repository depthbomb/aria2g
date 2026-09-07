package aria2g

import (
	"errors"
	"io"
	"math"
	"strings"
	"testing"
)

type failingResponseReader struct{}

func (failingResponseReader) Read(_ []byte) (int, error) {
	return 0, io.ErrUnexpectedEOF
}

func TestHTTPResponseLengthIsOnlyAHint(t *testing.T) {
	for _, hint := range []int64{-1, 0, 1, 4, 64, 1 << 21, math.MaxInt64} {
		data, err := readHTTPResponse(strings.NewReader("body"), 64, hint)
		if err != nil || string(data) != "body" {
			t.Fatalf("hint %d: body = %q, error = %v", hint, data, err)
		}

		_, err = readHTTPResponse(strings.NewReader(strings.Repeat("x", 65)), 64, hint)
		if !errors.Is(err, ErrResponseTooLarge) {
			t.Fatalf("hint %d: oversized response error = %v", hint, err)
		}
	}
	_, err := readHTTPResponse(failingResponseReader{}, 64, 4)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("truncated response error = %v", err)
	}
	data, err := readHTTPResponse(strings.NewReader("body"), math.MaxInt64, 4)
	if err != nil || string(data) != "body" {
		t.Fatalf("MaxInt64 limit: body = %q, error = %v", data, err)
	}
}
