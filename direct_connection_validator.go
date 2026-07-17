package nasapp

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-libp2p/p2p/protocol/ping"
	msmux "github.com/multiformats/go-multistream"
)

// newDirectConnectionValidator probes the exact direct connection selected by
// DCUtR. Using host.NewStream here could silently fall back to relay.
func newDirectConnectionValidator(timeout time.Duration) func(context.Context, network.Conn) error {
	return func(parent context.Context, conn network.Conn) error {
		if conn == nil {
			return errors.New("direct connection is nil")
		}
		if timeout <= 0 {
			return errors.New("direct connection validation timeout must be positive")
		}

		ctx, cancel := context.WithTimeout(parent, timeout)
		defer cancel()

		stream, err := conn.NewStream(ctx)
		if err != nil {
			return fmt.Errorf("open ping stream on direct connection: %w", err)
		}
		validated := false
		defer func() {
			if validated {
				_ = stream.Close()
			} else {
				_ = stream.Reset()
			}
		}()

		deadline, ok := ctx.Deadline()
		if !ok {
			return errors.New("direct connection validation has no deadline")
		}
		if err := stream.SetDeadline(deadline); err != nil {
			return fmt.Errorf("set direct ping deadline: %w", err)
		}

		selected, err := msmux.SelectOneOf([]protocol.ID{ping.ID}, stream)
		if err != nil {
			return fmt.Errorf("negotiate direct ping protocol: %w", err)
		}
		if err := stream.SetProtocol(selected); err != nil {
			return fmt.Errorf("record direct ping protocol: %w", err)
		}
		if err := stream.Scope().SetService(ping.ServiceName); err != nil {
			return fmt.Errorf("attach direct ping service scope: %w", err)
		}
		if err := stream.Scope().ReserveMemory(2*ping.PingSize, network.ReservationPriorityAlways); err != nil {
			return fmt.Errorf("reserve direct ping memory: %w", err)
		}
		defer stream.Scope().ReleaseMemory(2 * ping.PingSize)

		request := make([]byte, ping.PingSize)
		if _, err := rand.Read(request); err != nil {
			return fmt.Errorf("create direct ping payload: %w", err)
		}
		if err := writeDirectPingFull(stream, request); err != nil {
			return fmt.Errorf("write direct ping: %w", err)
		}

		response := make([]byte, ping.PingSize)
		if _, err := io.ReadFull(stream, response); err != nil {
			return fmt.Errorf("read direct ping: %w", err)
		}
		if !bytes.Equal(request, response) {
			return errors.New("direct ping response did not match request")
		}

		validated = true
		return nil
	}
}

func writeDirectPingFull(writer io.Writer, data []byte) error {
	for len(data) > 0 {
		written, err := writer.Write(data)
		if err != nil {
			return err
		}
		if written == 0 {
			return io.ErrShortWrite
		}
		data = data[written:]
	}
	return nil
}
