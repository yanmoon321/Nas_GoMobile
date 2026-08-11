package nasapp

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"time"

	libp2pcrypto "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/record"
	ma "github.com/multiformats/go-multiaddr"
)

var (
	errDirectoryEnvelopeEncoding  = errors.New("invalid peer directory envelope encoding")
	errDirectoryEnvelopeIntegrity = errors.New("peer directory envelope integrity failure")
	errDirectoryEnvelopeLifetime  = errors.New("invalid peer directory envelope lifetime")
)

const (
	directoryEnvelopeDomainV1           = "wxb-peer-directory-record-v1"
	directoryEnvelopeSchemaV1      byte = 1
	maxDirectoryPeerIDBytes             = 128
	maxDirectorySingleAddrBytes         = 2 * 1024
	maxDirectoryRecordPayloadBytes      = 20 * 1024
)

// 0x300001 is in multicodec's application-reserved range. The varint bytes
// are frozen because they are part of the signed envelope wire format.
var directoryEnvelopeCodecV1 = []byte{0x81, 0x80, 0xc0, 0x01}

type peerDirectoryRecordV1 struct {
	peerID             peer.ID
	addrs              []ma.Multiaddr
	targetNetworkEpoch uint64
	recordVersion      uint64
	issuedAt           time.Time
	expiresAt          time.Time
}

func (*peerDirectoryRecordV1) Domain() string {
	return directoryEnvelopeDomainV1
}

func (*peerDirectoryRecordV1) Codec() []byte {
	return append([]byte(nil), directoryEnvelopeCodecV1...)
}

func (r *peerDirectoryRecordV1) MarshalRecord() ([]byte, error) {
	if r == nil || r.targetNetworkEpoch == 0 || r.recordVersion == 0 ||
		r.issuedAt.IsZero() || !r.expiresAt.After(r.issuedAt) ||
		!isDirectoryMillisecondTime(r.issuedAt) || !isDirectoryMillisecondTime(r.expiresAt) {
		return nil, errDirectoryEnvelopeEncoding
	}
	peerBytes := []byte(r.peerID)
	if len(peerBytes) == 0 || len(peerBytes) > maxDirectoryPeerIDBytes {
		return nil, errDirectoryEnvelopeEncoding
	}
	if _, err := peer.IDFromBytes(peerBytes); err != nil {
		return nil, errDirectoryEnvelopeEncoding
	}
	canonical, err := canonicalDirectoryAddresses(r.peerID, r.addrs)
	if err != nil || !equalDirectoryAddresses(r.addrs, canonical) {
		return nil, errDirectoryEnvelopeEncoding
	}

	capacity := 1 + 2 + len(peerBytes) + 8*4 + 2
	for _, address := range canonical {
		capacity += 2 + len(address.Bytes())
	}
	if capacity > maxDirectoryRecordPayloadBytes {
		return nil, errDirectoryEnvelopeEncoding
	}
	payload := make([]byte, 0, capacity)
	payload = append(payload, directoryEnvelopeSchemaV1)
	payload = appendDirectoryUint16(payload, uint16(len(peerBytes)))
	payload = append(payload, peerBytes...)
	payload = appendDirectoryUint64(payload, r.targetNetworkEpoch)
	payload = appendDirectoryUint64(payload, r.recordVersion)
	payload = appendDirectoryUint64(payload, uint64(r.issuedAt.UnixMilli()))
	payload = appendDirectoryUint64(payload, uint64(r.expiresAt.UnixMilli()))
	payload = appendDirectoryUint16(payload, uint16(len(canonical)))
	for _, address := range canonical {
		encoded := address.Bytes()
		payload = appendDirectoryUint16(payload, uint16(len(encoded)))
		payload = append(payload, encoded...)
	}
	return payload, nil
}

func (r *peerDirectoryRecordV1) UnmarshalRecord(payload []byte) error {
	if r == nil || len(payload) == 0 || len(payload) > maxDirectoryRecordPayloadBytes {
		return errDirectoryEnvelopeEncoding
	}
	reader := directoryPayloadReader{payload: payload}
	schema, ok := reader.readByte()
	if !ok || schema != directoryEnvelopeSchemaV1 {
		return errDirectoryEnvelopeEncoding
	}
	peerLength, ok := reader.readUint16()
	if !ok || peerLength == 0 || int(peerLength) > maxDirectoryPeerIDBytes {
		return errDirectoryEnvelopeEncoding
	}
	peerBytes, ok := reader.readBytes(int(peerLength))
	if !ok {
		return errDirectoryEnvelopeEncoding
	}
	peerID, err := peer.IDFromBytes(peerBytes)
	if err != nil {
		return errDirectoryEnvelopeEncoding
	}
	epoch, ok := reader.readUint64()
	if !ok || epoch == 0 {
		return errDirectoryEnvelopeEncoding
	}
	version, ok := reader.readUint64()
	if !ok || version == 0 {
		return errDirectoryEnvelopeEncoding
	}
	issuedMillis, ok := reader.readInt64()
	if !ok {
		return errDirectoryEnvelopeEncoding
	}
	expiresMillis, ok := reader.readInt64()
	if !ok || expiresMillis <= issuedMillis {
		return errDirectoryEnvelopeEncoding
	}
	addressCount, ok := reader.readUint16()
	if !ok || addressCount == 0 || int(addressCount) > maxResolvedPeerRecordRawAddresses {
		return errDirectoryEnvelopeEncoding
	}
	addresses := make([]ma.Multiaddr, 0, int(addressCount))
	addressBytes := 0
	for i := 0; i < int(addressCount); i++ {
		length, ok := reader.readUint16()
		if !ok || length == 0 || int(length) > maxDirectorySingleAddrBytes {
			return errDirectoryEnvelopeEncoding
		}
		encoded, ok := reader.readBytes(int(length))
		if !ok {
			return errDirectoryEnvelopeEncoding
		}
		addressBytes += len(encoded)
		if addressBytes > maxResolvedPeerRecordAddressBytes {
			return errDirectoryEnvelopeEncoding
		}
		address, err := ma.NewMultiaddrBytes(encoded)
		if err != nil {
			return errDirectoryEnvelopeEncoding
		}
		addresses = append(addresses, address)
	}
	if !reader.exhausted() {
		return errDirectoryEnvelopeEncoding
	}
	canonical, err := canonicalDirectoryAddresses(peerID, addresses)
	if err != nil || !equalDirectoryAddresses(addresses, canonical) {
		return errDirectoryEnvelopeEncoding
	}

	r.peerID = peerID
	r.addrs = cloneDirectoryAddresses(canonical)
	r.targetNetworkEpoch = epoch
	r.recordVersion = version
	r.issuedAt = time.UnixMilli(issuedMillis).UTC()
	r.expiresAt = time.UnixMilli(expiresMillis).UTC()
	return nil
}

type libp2pDirectoryEnvelopeVerifier struct {
	now func() time.Time
}

func newLibp2pDirectoryEnvelopeVerifier(now func() time.Time) (*libp2pDirectoryEnvelopeVerifier, error) {
	if now == nil {
		return nil, errResolvedPeerRecordInvalid
	}
	return &libp2pDirectoryEnvelopeVerifier{now: now}, nil
}

func (v *libp2pDirectoryEnvelopeVerifier) verify(expected peer.ID, raw []byte) (verifiedDirectoryEnvelope, error) {
	if v == nil || v.now == nil || len(raw) == 0 || len(raw) > maxDirectoryEnvelopeBytes {
		return verifiedDirectoryEnvelope{}, errDirectoryEnvelopeEncoding
	}
	if _, err := peer.IDFromBytes([]byte(expected)); err != nil {
		return verifiedDirectoryEnvelope{}, errResolvedPeerRecordPeerMismatch
	}
	payload := new(peerDirectoryRecordV1)
	envelope, err := record.ConsumeTypedEnvelope(append([]byte(nil), raw...), payload)
	if err != nil {
		if errors.Is(err, errDirectoryEnvelopeEncoding) {
			return verifiedDirectoryEnvelope{}, errDirectoryEnvelopeEncoding
		}
		return verifiedDirectoryEnvelope{}, errors.Join(errDirectoryEnvelopeIntegrity, err)
	}
	if envelope == nil || envelope.PublicKey == nil {
		return verifiedDirectoryEnvelope{}, errDirectoryEnvelopeIntegrity
	}
	if !bytes.Equal(envelope.PayloadType, directoryEnvelopeCodecV1) {
		return verifiedDirectoryEnvelope{}, errDirectoryEnvelopeIntegrity
	}
	signer, err := peer.IDFromPublicKey(envelope.PublicKey)
	if err != nil {
		return verifiedDirectoryEnvelope{}, errDirectoryEnvelopeIntegrity
	}
	if signer != expected || payload.peerID != expected {
		return verifiedDirectoryEnvelope{}, errResolvedPeerRecordPeerMismatch
	}
	now := v.now()
	policy := defaultPeerRecordPolicy()
	if payload.issuedAt.After(now.Add(policy.maxClockSkew)) ||
		!payload.expiresAt.After(now) ||
		payload.expiresAt.Sub(payload.issuedAt) > policy.maxDirectoryTTL {
		return verifiedDirectoryEnvelope{}, errDirectoryEnvelopeLifetime
	}
	return verifiedDirectoryEnvelope{
		peerID:             payload.peerID,
		addrs:              cloneDirectoryAddresses(payload.addrs),
		targetNetworkEpoch: payload.targetNetworkEpoch,
		recordVersion:      payload.recordVersion,
		issuedAt:           payload.issuedAt,
		expiresAt:          payload.expiresAt,
	}, nil
}

func sealPeerDirectoryEnvelopeV1(
	privateKey libp2pcrypto.PrivKey,
	addresses []ma.Multiaddr,
	targetNetworkEpoch uint64,
	recordVersion uint64,
	issuedAt time.Time,
	expiresAt time.Time,
) ([]byte, error) {
	if isNilResolverDependency(privateKey) || targetNetworkEpoch == 0 || recordVersion == 0 ||
		issuedAt.IsZero() || !expiresAt.After(issuedAt) ||
		expiresAt.Sub(issuedAt) > defaultPeerRecordPolicy().maxDirectoryTTL {
		return nil, errDirectoryEnvelopeEncoding
	}
	target, err := peer.IDFromPublicKey(privateKey.GetPublic())
	if err != nil {
		return nil, errDirectoryEnvelopeIntegrity
	}
	canonical, err := canonicalDirectoryAddresses(target, addresses)
	if err != nil {
		return nil, errDirectoryEnvelopeEncoding
	}
	value := &peerDirectoryRecordV1{
		peerID:             target,
		addrs:              canonical,
		targetNetworkEpoch: targetNetworkEpoch,
		recordVersion:      recordVersion,
		issuedAt:           issuedAt.UTC(),
		expiresAt:          expiresAt.UTC(),
	}
	envelope, err := record.Seal(value, privateKey)
	if err != nil {
		return nil, fmt.Errorf("%w: seal record", errDirectoryEnvelopeIntegrity)
	}
	raw, err := envelope.Marshal()
	if err != nil {
		return nil, fmt.Errorf("%w: marshal envelope", errDirectoryEnvelopeEncoding)
	}
	if len(raw) == 0 || len(raw) > maxDirectoryEnvelopeBytes {
		return nil, errDirectoryEnvelopeEncoding
	}
	return raw, nil
}

func canonicalDirectoryAddresses(target peer.ID, addresses []ma.Multiaddr) ([]ma.Multiaddr, error) {
	normalized, err := normalizeResolvedPeerAddrs(target, addresses)
	if err != nil {
		return nil, err
	}
	for _, address := range normalized {
		if len(address.Bytes()) > maxDirectorySingleAddrBytes {
			return nil, errResolvedPeerRecordInvalid
		}
	}
	sort.Slice(normalized, func(i, j int) bool {
		return bytes.Compare(normalized[i].Bytes(), normalized[j].Bytes()) < 0
	})
	return cloneDirectoryAddresses(normalized), nil
}

func equalDirectoryAddresses(left, right []ma.Multiaddr) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if !bytes.Equal(left[i].Bytes(), right[i].Bytes()) {
			return false
		}
	}
	return true
}

func cloneDirectoryAddresses(addresses []ma.Multiaddr) []ma.Multiaddr {
	cloned := make([]ma.Multiaddr, len(addresses))
	for i, address := range addresses {
		cloned[i] = ma.StringCast(address.String())
	}
	return cloned
}

func isDirectoryMillisecondTime(value time.Time) bool {
	return value.Equal(time.UnixMilli(value.UnixMilli()))
}

func appendDirectoryUint16(destination []byte, value uint16) []byte {
	var encoded [2]byte
	binary.BigEndian.PutUint16(encoded[:], value)
	return append(destination, encoded[:]...)
}

func appendDirectoryUint64(destination []byte, value uint64) []byte {
	var encoded [8]byte
	binary.BigEndian.PutUint64(encoded[:], value)
	return append(destination, encoded[:]...)
}

type directoryPayloadReader struct {
	payload []byte
	offset  int
}

func (r *directoryPayloadReader) readByte() (byte, bool) {
	value, ok := r.readBytes(1)
	if !ok {
		return 0, false
	}
	return value[0], true
}

func (r *directoryPayloadReader) readUint16() (uint16, bool) {
	value, ok := r.readBytes(2)
	if !ok {
		return 0, false
	}
	return binary.BigEndian.Uint16(value), true
}

func (r *directoryPayloadReader) readUint64() (uint64, bool) {
	value, ok := r.readBytes(8)
	if !ok {
		return 0, false
	}
	return binary.BigEndian.Uint64(value), true
}

func (r *directoryPayloadReader) readInt64() (int64, bool) {
	value, ok := r.readUint64()
	return int64(value), ok
}

func (r *directoryPayloadReader) readBytes(length int) ([]byte, bool) {
	if r == nil || length < 0 || r.offset > len(r.payload)-length {
		return nil, false
	}
	value := r.payload[r.offset : r.offset+length]
	r.offset += length
	return value, true
}

func (r *directoryPayloadReader) exhausted() bool {
	return r != nil && r.offset == len(r.payload)
}
