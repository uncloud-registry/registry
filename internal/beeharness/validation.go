package beeharness

import (
	"bytes"
	"encoding/hex"

	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/soc"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

const streamPath = "/chunks/stream"

// chunkForAddress rebuilds an uploaded chunk and verifies it matches address.
// Small SOC payloads can also parse as CACs, so checking CAC against the
// requested address first and falling back to SOC matches Bee's decoder.
// For SOCs it returns the canonical /soc/{owner}/{id} path for diagnostics.
func chunkForAddress(address, data []byte) (swarm.Chunk, string, string, bool) {
	if len(address) != swarm.HashSize || len(data) < swarm.SpanSize {
		return nil, "", "", false
	}
	want := swarm.NewAddress(address)
	if ch, err := cac.NewWithDataSpan(data); err == nil && ch.Address().Equal(want) {
		return ch, "/chunks", "", true
	}
	ch := swarm.NewChunk(want, data)
	s, err := soc.FromChunkValidate(ch)
	if err != nil {
		return nil, "", "", false
	}
	return ch, "/soc/" + hex.EncodeToString(s.OwnerAddress()) + "/" + hex.EncodeToString(s.ID()), "sig=" + hex.EncodeToString(s.Signature()), true
}

// validateStamp decodes raw, requires the configured batch, and requires the
// recovered signer to be the configured owner for addr.
func (s *Server) validateStamp(raw []byte, addr swarm.Address) (*postage.Stamp, bool) {
	if len(raw) != postage.StampSize {
		return nil, false
	}
	s.optsMu.RLock()
	batchID, batchOwner := s.opts.BatchID, s.opts.BatchOwner
	s.optsMu.RUnlock()
	var st postage.Stamp
	if err := st.UnmarshalBinary(raw); err != nil {
		return nil, false
	}
	if !bytes.Equal(st.BatchID(), batchID[:]) {
		return nil, false
	}
	owner, err := postage.RecoverBatchOwner(addr, &st)
	if err != nil {
		return nil, false
	}
	if !bytes.Equal(owner, batchOwner.Bytes()) {
		return nil, false
	}
	return &st, true
}
