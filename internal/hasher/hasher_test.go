package hasher

import (
	"bytes"
	"strings"
	"testing"
)

func TestSumDeterministic(t *testing.T) {
	a, na, err := Sum(strings.NewReader("hello world"))
	if err != nil {
		t.Fatal(err)
	}
	b, nb, err := Sum(strings.NewReader("hello world"))
	if err != nil {
		t.Fatal(err)
	}
	if a != b {
		t.Fatalf("blake3 sums differ: %s vs %s", a, b)
	}
	if na != 11 || nb != 11 {
		t.Fatalf("size mismatch %d %d", na, nb)
	}
}

func TestTeeWriter(t *testing.T) {
	var sink bytes.Buffer
	tee := NewTeeWriter(&sink)
	in := []byte("just some bytes that go through the tee")
	if _, err := tee.Write(in); err != nil {
		t.Fatal(err)
	}
	want := SumBytes(in)
	if got := tee.Sum(); got != want {
		t.Fatalf("tee hash %s != direct %s", got, want)
	}
	if !bytes.Equal(sink.Bytes(), in) {
		t.Fatalf("tee did not forward bytes verbatim")
	}
	if int(tee.Bytes()) != len(in) {
		t.Fatalf("tee byte count off: %d vs %d", tee.Bytes(), len(in))
	}
}
