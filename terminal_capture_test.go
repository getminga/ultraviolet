package uv

import (
	"context"
	"io"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestTerminalReadCaptureSurvivesDeferredDelivery(t *testing.T) {
	r1, r2 := &InputCapture{Value: 1}, &InputCapture{Value: 2}
	tty, events, captures, current := captureTestReader(t, r1, nil)

	captureTestWrite(t, tty, captures, "y", r1)
	current.Store(r2)
	if got := captureTestReceive(t, events); got.Capture != r1 || got.Event.(KeyPressEvent).Code != 'y' {
		t.Fatalf("queued key did not retain the context present when it was read: %+v", got)
	}

	captureTestWrite(t, tty, captures, "y", r2)
	if got := captureTestReceive(t, events); got.Capture != r2 || got.Event.(KeyPressEvent).Code != 'y' {
		t.Fatalf("fresh key did not use the new context: %+v", got)
	}
}

func TestTerminalReadCaptureRejectsMixedSequence(t *testing.T) {
	r1, r2 := &InputCapture{Value: 1}, &InputCapture{Value: 2}
	tty, events, captures, current := captureTestReader(t, r1, nil)

	captureTestWrite(t, tty, captures, "\x1b", r1)
	current.Store(r2)
	captureTestWrite(t, tty, captures, "[Ay", r2)
	if got := captureTestReceive(t, events); got.Capture != nil || got.Event.(KeyPressEvent).Code != KeyUp {
		t.Fatalf("mixed sequence acquired an unrelated input context: %+v", got)
	}

	if got := captureTestReceive(t, events); got.Capture != r2 || got.Event.(KeyPressEvent).Code != 'y' {
		t.Fatalf("the mixed sequence poisoned the next fresh key: %+v", got)
	}
}

func TestTerminalReadCaptureUserEvents(t *testing.T) {
	for _, tt := range []struct {
		name  string
		input string
		want  Event
	}{
		{"wheel", "\x1b[<64;33;17M", MouseWheelEvent{X: 32, Y: 16, Button: MouseWheelUp}},
		{"motion", "\x1b[<32;33;17M", MouseMotionEvent{X: 32, Y: 16, Button: MouseLeft}},
		{"release", "\x1b[<0;33;17m", MouseReleaseEvent{X: 32, Y: 16, Button: MouseLeft}},
		{"key-release", "\x1b[1;4:3B", KeyReleaseEvent{Code: KeyDown, Mod: ModShift | ModAlt}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r1, r2 := &InputCapture{Value: 1}, &InputCapture{Value: 2}
			tty, events, captures, current := captureTestReader(t, r1, nil)

			captureTestWrite(t, tty, captures, tt.input, r1)
			current.Store(r2)
			if got, want := captureTestEvent(t, events), (CapturedInput{Event: tt.want, Capture: r1}); got != want {
				t.Fatalf("deferred input: got %#v, want %#v", got, want)
			}

			captureTestWrite(t, tty, captures, tt.input, r2)
			if got, want := captureTestEvent(t, events), (CapturedInput{Event: tt.want, Capture: r2}); got != want {
				t.Fatalf("fresh input: got %#v, want %#v", got, want)
			}

			current.Store(nil)
			captureTestWrite(t, tty, captures, tt.input, nil)
			if got, want := captureTestEvent(t, events), (CapturedInput{Event: tt.want}); got != want {
				t.Fatalf("unresolved input: got %#v, want %#v", got, want)
			}
		})
		t.Run(tt.name+"/noncapturing", func(t *testing.T) {
			reader := NewTerminalReader(strings.NewReader(tt.input), "xterm-256color")
			events := make(chan Event, len(tt.input))
			if err := reader.StreamEvents(t.Context(), events); err != nil {
				t.Fatal(err)
			}
			if len(events) != 1 {
				t.Fatalf("got %d events, want one", len(events))
			}
			if got := <-events; got != tt.want {
				t.Fatalf("noncapturing input: got %#v, want %#v", got, tt.want)
			}
		})
	}
}

func TestTerminalReadCaptureSplitReports(t *testing.T) {
	r1, r2 := &InputCapture{Value: 1}, &InputCapture{Value: 2}
	for _, report := range []struct {
		name   string
		tail   string
		input  Event
		repeat int
		reply  []Event
	}{
		{"wheel", "<64;33;17M", MouseWheelEvent{X: 32, Y: 16, Button: MouseWheelUp}, 1, nil},
		{"motion", "<32;33;17M", MouseMotionEvent{X: 32, Y: 16, Button: MouseLeft}, 1, nil},
		{"release", "<0;33;17m", MouseReleaseEvent{X: 32, Y: 16, Button: MouseLeft}, 1, nil},
		{"key-release", "1;4:3B", KeyReleaseEvent{Code: KeyDown, Mod: ModShift | ModAlt}, 1, nil},
		{"ambiguous-report", "1;2R", KeyPressEvent{Code: KeyF3, Mod: ModShift}, 1, []Event{CursorPositionEvent{X: 1, Y: 0}}},
		{"repeated-key-release", "40;80;0;0;0;2_", KeyReleaseEvent{Code: KeyDown, BaseCode: KeyDown}, 2, nil},
	} {
		for _, tt := range []struct {
			name string
			next *InputCapture
			want *InputCapture
		}{
			{"same", r1, r1},
			{"mixed", r2, nil},
			{"unresolved", nil, nil},
		} {
			t.Run(report.name+"/"+tt.name, func(t *testing.T) {
				tty, events, captures, current := captureTestReader(t, r1, nil)
				captureTestWrite(t, tty, captures, "\x1b[", r1)
				current.Store(tt.next)
				captureTestWrite(t, tty, captures, report.tail+"y", tt.next)

				var want []Event
				for range report.repeat {
					want = append(want, CapturedInput{Event: report.input, Capture: tt.want})
				}
				want = append(want, report.reply...)
				want = append(want, CapturedInput{Event: KeyPressEvent{Code: 'y', Text: "y"}, Capture: tt.next})
				got := make([]Event, len(want))
				for i := range got {
					got[i] = captureTestEvent(t, events)
				}
				if !slices.Equal(got, want) {
					t.Fatalf("split report and following input: got %#v, want %#v", got, want)
				}
			})
		}
	}
}

func TestTerminalReadCaptureControlEvents(t *testing.T) {
	r1 := &InputCapture{Value: 1}
	tty, events, captures, _ := captureTestReader(t, r1, nil)
	captureTestWrite(t, tty, captures, "\x1b[I\x1b[O\x1b[48;24;80;480;800t\x1b[12;34R", r1)
	want := []Event{
		FocusEvent{},
		BlurEvent{},
		WindowSizeEvent{Width: 80, Height: 24},
		PixelSizeEvent{Width: 800, Height: 480},
		CursorPositionEvent{X: 33, Y: 11},
	}
	got := make([]Event, len(want))
	for i := range got {
		got[i] = captureTestEvent(t, events)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("control events: got %#v, want %#v", got, want)
	}
}

func TestTerminalReadCaptureRejectsAViewChangeInsideTheRead(t *testing.T) {
	r1, r2 := &InputCapture{Value: 1}, &InputCapture{Value: 2}
	acquired, resume := make(chan struct{}), make(chan struct{})
	hold := true
	defer func() {
		if hold {
			close(resume)
		}
	}()
	tty, events, captures, current := captureTestReader(t, r1, func() {
		select {
		case <-acquired:
		default:
			close(acquired)
			<-resume
		}
	})
	if _, err := io.WriteString(tty, "y"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-acquired:
	case <-time.After(time.Second):
		t.Fatal("the real descriptor never yielded its bytes")
	}
	current.Store(r2)
	close(resume)
	hold = false
	assertCaptureSample(t, captures, r1)
	assertCaptureSample(t, captures, r2)
	if got := captureTestReceive(t, events); got.Capture != nil || got.Event.(KeyPressEvent).Code != 'y' {
		t.Fatalf("a key acquired before R2 was assigned authority: %+v", got)
	}
	captureTestWrite(t, tty, captures, "y", r2)
	if got := captureTestReceive(t, events); got.Capture != r2 {
		t.Fatalf("the first known R2 read was discarded: %+v", got)
	}
}

func TestTerminalReadCaptureBindsBracketedPasteToItsStart(t *testing.T) {
	r1, r2 := &InputCapture{Value: 1}, &InputCapture{Value: 2}
	tty, events, captures, current := captureTestReader(t, r1, nil)

	captureTestWrite(t, tty, captures, "\x1b[200~y", r1)
	if _, ok := captureTestEvent(t, events).(PasteStartEvent); !ok {
		t.Fatal("terminal did not start bracketed paste")
	}
	current.Store(r2)
	captureTestWrite(t, tty, captures, "\u0301\x1b[201~", r2)
	if got := captureTestReceive(t, events); got.Capture != r1 || got.Event.(PasteEvent).Content != "y\u0301" {
		t.Fatalf("completed paste did not retain its start context and exact text: %+v", got)
	}
	if _, ok := captureTestEvent(t, events).(PasteEndEvent); !ok {
		t.Fatal("terminal did not end bracketed paste")
	}

	captureTestWrite(t, tty, captures, "\x1b[200~fresh\x1b[201~", r2)
	captureTestEvent(t, events) // paste start
	if got := captureTestReceive(t, events); got.Capture != r2 || got.Event.(PasteEvent).Content != "fresh" {
		t.Fatalf("fresh paste did not use the new context: %+v", got)
	}
	captureTestEvent(t, events) // paste end

	current.Store(r1)
	captureTestWrite(t, tty, captures, "\x1b[200", r1)
	current.Store(r2)
	captureTestWrite(t, tty, captures, "~mixed\x1b[201~", r2)
	captureTestEvent(t, events) // paste start
	if got := captureTestReceive(t, events); got.Capture != nil || got.Event.(PasteEvent).Content != "mixed" {
		t.Fatalf("paste with an unresolved start acquired context from later bytes: %+v", got)
	}
	captureTestEvent(t, events) // paste end
}

type captureTestFile struct {
	*os.File
	afterRead func()
}

func (f captureTestFile) Read(p []byte) (int, error) {
	n, err := f.File.Read(p)
	if n > 0 {
		f.afterRead()
	}
	return n, err
}

func captureTestReader(t *testing.T, initial *InputCapture, afterRead func()) (*os.File, <-chan Event, <-chan *InputCapture, *atomic.Pointer[InputCapture]) {
	t.Helper()
	input, tty, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = input.Close(); _ = tty.Close() })
	var source io.Reader = input
	if afterRead != nil {
		source = captureTestFile{File: input, afterRead: afterRead}
	}
	ctx, cancel := context.WithCancel(context.Background())
	var current atomic.Pointer[InputCapture]
	current.Store(initial)
	captures := make(chan *InputCapture, 2)
	events := make(chan Event)
	done := make(chan error, 1)
	inputSource, err := NewCapturedCancelReader(source, func() *InputCapture {
		stamp := current.Load()
		captures <- stamp
		return stamp
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = inputSource.Close() })
	reader := NewTerminalReader(inputSource, "xterm-256color")
	reader.EscTimeout = time.Hour
	go func() { done <- reader.StreamEvents(ctx, events) }()
	t.Cleanup(func() {
		cancel()
		_ = tty.Close()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("terminal reader did not stop")
		}
	})
	return tty, events, captures, &current
}

func captureTestWrite(t *testing.T, tty *os.File, captures <-chan *InputCapture, input string, want *InputCapture) {
	t.Helper()
	if _, err := io.WriteString(tty, input); err != nil {
		t.Fatal(err)
	}
	assertCaptureSample(t, captures, want)
	assertCaptureSample(t, captures, want)
}

func assertCaptureSample(t *testing.T, captures <-chan *InputCapture, want *InputCapture) {
	t.Helper()
	select {
	case got := <-captures:
		if got != want {
			t.Fatalf("input was acquired in context %v, want %v", got, want)
		}
	case <-time.After(time.Second):
		t.Fatal("terminal did not acquire input")
	}
}

func captureTestReceive(t *testing.T, events <-chan Event) CapturedInput {
	t.Helper()
	return captureTestEvent(t, events).(CapturedInput)
}

func captureTestEvent(t *testing.T, events <-chan Event) Event {
	t.Helper()
	select {
	case event := <-events:
		return event
	case <-time.After(time.Second):
		t.Fatal("terminal did not decode input")
		return nil
	}
}
