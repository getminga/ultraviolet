package uv

import (
	"io"

	"github.com/muesli/cancelreader"
)

// InputCapture carries an immutable application value. Its pointer identifies one publication and must not be reused after a different context is published.
type InputCapture struct {
	Value any
}

// CapturedInput carries presentation context for a key or mouse event, or for the start of a bracketed paste. A nil Capture means that context was unresolved.
type CapturedInput struct {
	Event   Event
	Capture *InputCapture
}

// NewCapturedCancelReader opts TerminalReader into CapturedInput. It samples the context immediately before and after a ready file read and keeps it only if both samples match. With generic readers without a file descriptor, even the wait for input is part of the read, so it can also make the context unresolved.
func NewCapturedCancelReader(input io.Reader, current func() *InputCapture) (cancelreader.CancelReader, error) {
	capture := &inputCaptureReader{input: input, current: current}
	var source io.Reader = capture
	if file, ok := input.(cancelreader.File); ok {
		// Keep the file descriptor visible to the readiness and cancellation layer.
		source = capturedInputFile{File: file, capture: capture}
	}
	reader, err := NewCancelReader(source)
	if err != nil {
		return nil, err
	}
	return &capturedCancelReader{CancelReader: reader, capture: capture}, nil
}

type capturedCancelReader struct {
	cancelreader.CancelReader
	capture *inputCaptureReader
}

type capturedInputFile struct {
	cancelreader.File
	capture *inputCaptureReader
}

func (f capturedInputFile) Read(p []byte) (int, error) { return f.capture.Read(p) }

type inputCaptureReader struct {
	input   io.Reader
	current func() *InputCapture
	last    *InputCapture
}

func (r *inputCaptureReader) Read(p []byte) (int, error) {
	before := r.current()
	n, err := r.input.Read(p)
	r.last = r.unchanged(before)
	return n, err
}

func (r *inputCaptureReader) unchanged(before *InputCapture) *InputCapture {
	if before == r.current() {
		return before
	}
	return nil
}

type inputSpan struct {
	length  int
	capture *InputCapture
}

type inputSpans []inputSpan

func (s *inputSpans) add(length int, capture *InputCapture) {
	if length == 0 {
		return
	}
	if last := len(*s) - 1; last >= 0 && (*s)[last].capture == capture {
		(*s)[last].length += length
		return
	}
	*s = append(*s, inputSpan{length: length, capture: capture})
}

func (s *inputSpans) discard(length int) {
	i := 0
	for i < len(*s) && length >= (*s)[i].length {
		length -= (*s)[i].length
		i++
	}
	remaining := *s
	if i < len(remaining) {
		remaining[i].length -= length
	}
	if i == 0 {
		return
	}
	n := copy(remaining, remaining[i:])
	clear(remaining[n:])
	*s = remaining[:n]
}

func (s inputSpans) context(offset, length int) *InputCapture {
	for _, span := range s {
		if offset < span.length {
			if offset+length <= span.length {
				return span.capture
			}
			return nil
		}
		offset -= span.length
	}
	return nil
}
