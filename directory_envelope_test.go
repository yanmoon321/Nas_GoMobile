package nasapp

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"testing"
	"time"

	libp2pcrypto "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/record"
	ma "github.com/multiformats/go-multiaddr"
)

func TestDirectoryEnvelopeRoundTripVerifiesSignerAndCanonicalPayload(t *testing.T) {
	privateKey := fixedDirectoryEnvelopePrivateKey(t)
	target, err := peer.IDFromPrivateKey(privateKey)
	if err != nil {
		t.Fatal(err)
	}
	now := time.UnixMilli(1_720_000_000_000)
	addresses := []ma.Multiaddr{
		ma.StringCast("/ip4/203.0.113.20/tcp/4001"),
		ma.StringCast("/ip4/198.51.100.10/udp/4001/quic-v1"),
		ma.StringCast("/ip4/203.0.113.20/tcp/4001"),
	}
	raw, err := sealPeerDirectoryEnvelopeV1(
		privateKey,
		addresses,
		7,
		9,
		now,
		now.Add(4*time.Minute),
	)
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := newLibp2pDirectoryEnvelopeVerifier(func() time.Time {
		return now.Add(time.Minute)
	})
	if err != nil {
		t.Fatal(err)
	}
	verified, err := verifier.verify(target, raw)
	if err != nil {
		t.Fatal(err)
	}
	if verified.peerID != target || verified.targetNetworkEpoch != 7 || verified.recordVersion != 9 {
		t.Fatalf("verified directory identity/version = %+v", verified)
	}
	if !verified.issuedAt.Equal(now) || !verified.expiresAt.Equal(now.Add(4*time.Minute)) {
		t.Fatalf("verified directory lifetime = %s..%s", verified.issuedAt, verified.expiresAt)
	}
	wantAddresses := []string{
		"/ip4/198.51.100.10/udp/4001/quic-v1",
		"/ip4/203.0.113.20/tcp/4001",
	}
	if len(verified.addrs) != len(wantAddresses) {
		t.Fatalf("verified directory addresses = %v", verified.addrs)
	}
	for i, want := range wantAddresses {
		if got := verified.addrs[i].String(); got != want {
			t.Fatalf("verified directory address[%d] = %s, want %s", i, got, want)
		}
	}
}

func TestDirectoryEnvelopeRejectsTamperingSignerMismatchAndUnsafeLifetime(t *testing.T) {
	privateKey := fixedDirectoryEnvelopePrivateKey(t)
	target, err := peer.IDFromPrivateKey(privateKey)
	if err != nil {
		t.Fatal(err)
	}
	now := time.UnixMilli(1_720_000_000_000)
	address := []ma.Multiaddr{ma.StringCast("/ip4/203.0.113.30/tcp/4001")}
	verifier, err := newLibp2pDirectoryEnvelopeVerifier(func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}

	valid, err := sealPeerDirectoryEnvelopeV1(privateKey, address, 1, 1, now, now.Add(4*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	tampered := append([]byte(nil), valid...)
	tampered[len(tampered)-1] ^= 0x01
	if _, err := verifier.verify(target, tampered); !errors.Is(err, errDirectoryEnvelopeIntegrity) {
		t.Fatalf("tampered envelope error = %v", err)
	}
	otherKey, _, err := libp2pcrypto.GenerateEd25519Key(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	otherPeer, err := peer.IDFromPrivateKey(otherKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := verifier.verify(otherPeer, valid); !errors.Is(err, errResolvedPeerRecordPeerMismatch) {
		t.Fatalf("signer/target mismatch error = %v", err)
	}

	tests := []struct {
		name      string
		issuedAt  time.Time
		expiresAt time.Time
	}{
		{name: "expired", issuedAt: now.Add(-4 * time.Minute), expiresAt: now},
		{name: "ttl too long", issuedAt: now, expiresAt: now.Add(5*time.Minute + time.Millisecond)},
		{name: "future issued", issuedAt: now.Add(30*time.Second + time.Millisecond), expiresAt: now.Add(4 * time.Minute)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			raw := sealDirectoryRecordForTest(t, privateKey, &peerDirectoryRecordV1{
				peerID:             target,
				addrs:              address,
				targetNetworkEpoch: 1,
				recordVersion:      2,
				issuedAt:           test.issuedAt,
				expiresAt:          test.expiresAt,
			})
			if _, err := verifier.verify(target, raw); !errors.Is(err, errDirectoryEnvelopeLifetime) {
				t.Fatalf("unsafe lifetime error = %v", err)
			}
		})
	}
}

func TestDirectoryRecordPayloadRejectsNonCanonicalAndTrailingBytes(t *testing.T) {
	privateKey := fixedDirectoryEnvelopePrivateKey(t)
	target, err := peer.IDFromPrivateKey(privateKey)
	if err != nil {
		t.Fatal(err)
	}
	now := time.UnixMilli(1_720_000_000_000)
	record := &peerDirectoryRecordV1{
		peerID:             target,
		addrs:              []ma.Multiaddr{ma.StringCast("/ip4/203.0.113.40/tcp/4001")},
		targetNetworkEpoch: 2,
		recordVersion:      3,
		issuedAt:           now,
		expiresAt:          now.Add(4 * time.Minute),
	}
	payload, err := record.MarshalRecord()
	if err != nil {
		t.Fatal(err)
	}
	var decoded peerDirectoryRecordV1
	if err := decoded.UnmarshalRecord(payload); err != nil {
		t.Fatal(err)
	}
	reencoded, err := decoded.MarshalRecord()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(payload, reencoded) {
		t.Fatal("directory payload did not round-trip canonically")
	}
	if err := decoded.UnmarshalRecord(append(append([]byte(nil), payload...), 0)); !errors.Is(err, errDirectoryEnvelopeEncoding) {
		t.Fatalf("trailing payload error = %v", err)
	}

	nonCanonical := *record
	nonCanonical.addrs = []ma.Multiaddr{
		ma.StringCast("/ip4/203.0.113.41/tcp/4001"),
		ma.StringCast("/ip4/203.0.113.40/tcp/4001"),
	}
	if _, err := nonCanonical.MarshalRecord(); !errors.Is(err, errDirectoryEnvelopeEncoding) {
		t.Fatalf("unsorted payload error = %v", err)
	}
}

func TestDirectoryEnvelopeFreezesDomainCodecAndSizeBoundary(t *testing.T) {
	if directoryEnvelopeDomainV1 != "wxb-peer-directory-record-v1" {
		t.Fatalf("directory envelope domain = %q", directoryEnvelopeDomainV1)
	}
	wantCodec := []byte{0x81, 0x80, 0xc0, 0x01}
	if !bytes.Equal(directoryEnvelopeCodecV1, wantCodec) {
		t.Fatalf("directory envelope codec = %x, want %x", directoryEnvelopeCodecV1, wantCodec)
	}
	verifier, err := newLibp2pDirectoryEnvelopeVerifier(time.Now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := verifier.verify(newTestPeerID(t), make([]byte, maxDirectoryEnvelopeBytes+1)); !errors.Is(err, errDirectoryEnvelopeEncoding) {
		t.Fatalf("oversized envelope error = %v", err)
	}

	privateKey := fixedDirectoryEnvelopePrivateKey(t)
	target, err := peer.IDFromPrivateKey(privateKey)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	wrongCodec := &wrongCodecDirectoryRecord{peerDirectoryRecordV1: &peerDirectoryRecordV1{
		peerID:             target,
		addrs:              []ma.Multiaddr{ma.StringCast("/ip4/203.0.113.60/tcp/4001")},
		targetNetworkEpoch: 1,
		recordVersion:      1,
		issuedAt:           now,
		expiresAt:          now.Add(time.Minute),
	}}
	raw := sealDirectoryRecordForTest(t, privateKey, wrongCodec)
	if _, err := verifier.verify(target, raw); !errors.Is(err, errDirectoryEnvelopeIntegrity) {
		t.Fatalf("wrong payload codec error = %v", err)
	}
}

func FuzzPeerDirectoryRecordV1Unmarshal(f *testing.F) {
	seed := bytes.Repeat([]byte{0x42}, ed25519.SeedSize)
	privateKey, err := libp2pcrypto.UnmarshalEd25519PrivateKey(ed25519.NewKeyFromSeed(seed))
	if err != nil {
		f.Fatal(err)
	}
	target, err := peer.IDFromPrivateKey(privateKey)
	if err != nil {
		f.Fatal(err)
	}
	now := time.UnixMilli(1_720_000_000_000)
	valid := &peerDirectoryRecordV1{
		peerID:             target,
		addrs:              []ma.Multiaddr{ma.StringCast("/ip4/203.0.113.50/tcp/4001")},
		targetNetworkEpoch: 1,
		recordVersion:      1,
		issuedAt:           now,
		expiresAt:          now.Add(time.Minute),
	}
	payload, err := valid.MarshalRecord()
	if err != nil {
		f.Fatal(err)
	}
	f.Add([]byte{})
	f.Add([]byte{directoryEnvelopeSchemaV1})
	f.Add(payload)
	f.Fuzz(func(t *testing.T, candidate []byte) {
		var decoded peerDirectoryRecordV1
		if err := decoded.UnmarshalRecord(candidate); err != nil {
			return
		}
		reencoded, err := decoded.MarshalRecord()
		if err != nil {
			t.Fatalf("accepted payload could not be re-encoded: %v", err)
		}
		if !bytes.Equal(candidate, reencoded) {
			t.Fatal("accepted payload was not canonical")
		}
	})
}

func fixedDirectoryEnvelopePrivateKey(t *testing.T) libp2pcrypto.PrivKey {
	t.Helper()
	seed := bytes.Repeat([]byte{0x42}, ed25519.SeedSize)
	privateKey, err := libp2pcrypto.UnmarshalEd25519PrivateKey(ed25519.NewKeyFromSeed(seed))
	if err != nil {
		t.Fatal(err)
	}
	return privateKey
}

func sealDirectoryRecordForTest(t *testing.T, privateKey libp2pcrypto.PrivKey, value record.Record) []byte {
	t.Helper()
	envelope, err := record.Seal(value, privateKey)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := envelope.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

type wrongCodecDirectoryRecord struct {
	*peerDirectoryRecordV1
}

func (*wrongCodecDirectoryRecord) Codec() []byte {
	return []byte{0x82, 0x80, 0xc0, 0x01}
}
