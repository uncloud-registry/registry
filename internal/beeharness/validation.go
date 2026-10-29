package beeharness

import (
	"bytes"
	"encoding/hex"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

const (
	chunksPath     = "/chunks"
	socPath        = "/soc"
	deferredHeader = "Swarm-Deferred-Upload"
	stampHeader    = "Swarm-Postage-Stamp"

	// socSignatureSize is the fixed ECDSA signature length Bee sends as the SOC
	// sig query parameter.
	socSignatureSize = 65

	// maxBody is the largest valid CAC/SOC-wrapped chunk body: the fixed chunk
	// size plus the span prefix. Anything longer is rejected before parsing.
	maxBody = swarm.ChunkSize + swarm.SpanSize
)

func writeStatus(w http.ResponseWriter, code int) int {
	w.WriteHeader(code)
	return code
}

// readBody reads at most one byte past maxBody so oversize bodies are detected
// without buffering them; the bool is true when the body exceeds maxBody.
func readBody(r *http.Request) ([]byte, bool) {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBody+1))
	if err != nil {
		return nil, true
	}
	return body, len(body) > maxBody
}

// deferredUploadOK requires exactly one Swarm-Deferred-Upload header whose value
// is exactly "false". Header.Get is insufficient: it would accept a repeated or
// a "true" header.
func deferredUploadOK(r *http.Request) bool {
	v := r.Header.Values(deferredHeader)
	return len(v) == 1 && v[0] == "false"
}

// stampBytes requires exactly one hex-encoded 113-byte stamp header.
func stampBytes(r *http.Request) ([]byte, bool) {
	v := r.Header.Values(stampHeader)
	if len(v) != 1 {
		return nil, false
	}
	raw, err := hex.DecodeString(v[0])
	if err != nil || len(raw) != postage.StampSize {
		return nil, false
	}
	return raw, true
}

// validateStamp decodes raw, requires the configured batch, and requires the
// recovered signer to be the configured owner for addr.
func (s *Server) validateStamp(raw []byte, addr swarm.Address) (*postage.Stamp, bool) {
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

// parseSOCRoute requires /soc/{20-byte owner}/{32-byte id} whose owner, id and
// sig are canonical lowercase hex, and exactly one sig query parameter with
// exactly one value and no other query keys.
func parseSOCRoute(path string, q url.Values) (owner, id, sig []byte, ok bool) {
	rest, found := strings.CutPrefix(path, socPath+"/")
	if !found {
		return nil, nil, nil, false
	}
	parts := strings.Split(rest, "/")
	if len(parts) != 2 {
		return nil, nil, nil, false
	}
	if !isCanonicalHex(parts[0], common.AddressLength) || !isCanonicalHex(parts[1], swarm.HashSize) {
		return nil, nil, nil, false
	}
	// Reject any query that is not exactly {sig: [one value]}: extra keys or a
	// repeated sig must not be smuggled past the canonical single-signature
	// contract.
	if len(q) != 1 {
		return nil, nil, nil, false
	}
	sigs := q["sig"]
	if len(sigs) != 1 || !isCanonicalHex(sigs[0], socSignatureSize) {
		return nil, nil, nil, false
	}
	owner, _ = hex.DecodeString(parts[0])
	id, _ = hex.DecodeString(parts[1])
	sig, _ = hex.DecodeString(sigs[0])
	return owner, id, sig, true
}

// isCanonicalHex reports whether s is exactly 2*n lowercase hex characters.
func isCanonicalHex(s string, n int) bool {
	if len(s) != 2*n {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') {
			continue
		}
		return false
	}
	return true
}

// isLowercaseHex64 reports whether s is exactly 64 lowercase hex characters.
func isLowercaseHex64(s string) bool {
	return isCanonicalHex(s, swarm.HashSize)
}
