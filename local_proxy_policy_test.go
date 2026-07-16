package nasapp

import (
	"errors"
	"testing"
)

func TestProxyStreamErrorClassificationControlsRetry(t *testing.T) {
	tests := []struct {
		name      string
		err       error
		wantClass string
		wantRetry bool
	}{
		{
			name:      "nil",
			wantClass: "",
		},
		{
			name:      "dial backoff",
			err:       errors.New("dial backoff"),
			wantClass: "dial_backoff",
			wantRetry: true,
		},
		{
			name:      "no active dial",
			err:       errors.New("no active dial"),
			wantClass: "no_active_dial",
			wantRetry: true,
		},
		{
			name:      "no good addresses",
			err:       errors.New("no good addresses"),
			wantClass: "no_good_addresses",
			wantRetry: true,
		},
		{
			name:      "protocol unsupported",
			err:       errors.New("protocol not supported"),
			wantClass: "protocol_not_supported",
		},
		{
			name:      "unknown",
			err:       errors.New("stream reset"),
			wantClass: "unknown",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			class := classifyStreamError(tt.err)
			if class != tt.wantClass {
				t.Fatalf("classifyStreamError(%v) = %q, want %q", tt.err, class, tt.wantClass)
			}
			if got := shouldRetryStreamOpen(class); got != tt.wantRetry {
				t.Fatalf("shouldRetryStreamOpen(%q) = %t, want %t", class, got, tt.wantRetry)
			}
		})
	}
}
