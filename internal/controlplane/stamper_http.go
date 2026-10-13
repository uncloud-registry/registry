package controlplane

import (
	"encoding/base64"
	"encoding/hex"
	"errors"
	"io"
	"net/http"

	"github.com/uncloud-registry/registry/internal/publish"
	"github.com/uncloud-registry/registry/internal/stamper"
)

// internalStampsBodyLimit bounds the POST /internal/v1/stamps request body.
// 256 KiB fits 2048 minimal (addr-only) items with headroom; a request carrying
// explicit per-item ids for a full page will exceed it and is rejected before
// decode.
const internalStampsBodyLimit = 256 * 1024

// stampRequest is the exact request contract for POST /internal/v1/stamps.
type stampRequest struct {
	RegistryID int64              `json:"registry_id"`
	BatchID    string             `json:"batch_id"`
	Items      []stampRequestItem `json:"items"`
}

// stampRequestItem is one reservation request. ID is optional: omitted or empty
// means ID == Addr (a content-addressed chunk).
type stampRequestItem struct {
	Addr string `json:"addr"`
	ID   string `json:"id"`
}

// stampResponse is the exact success body: standard base64 of each 113-byte
// stamp, in request order.
type stampResponse struct {
	Stamps []string `json:"stamps"`
}

// handleStamps serves POST /internal/v1/stamps.
//
// HONEST LIMIT: the internal credential is ONE shared secret for the whole data
// plane, so registry_id in the body is a claim, not an identity. The ownership
// check prevents bugs and cross-registry mistakes; it does not stop a
// compromised registry process that already holds the secret. Per-registry
// credentials are out of scope.
func (s *InternalFeedServer) handleStamps(w http.ResponseWriter, r *http.Request) {
	if !s.checkCredential(r) {
		s.logger().Warn("internal credential rejected", "component", "controlplane-internal", "path", publish.InternalStampsPath)
		w.WriteHeader(http.StatusUnauthorized)
		return
	}

	data, ok := s.readBoundedBodyLimited(w, r, internalStampsBodyLimit, http.StatusRequestEntityTooLarge, "body_too_large")
	if !ok {
		return
	}

	var req stampRequest
	if err := decodeStrictJSON(data, &req); err != nil {
		writeStampsError(w, http.StatusBadRequest, "bad_request")
		return
	}
	if req.RegistryID <= 0 || req.Items == nil {
		writeStampsError(w, http.StatusBadRequest, "bad_request")
		return
	}
	batchID, ok := decodeHex32(req.BatchID)
	if !ok {
		writeStampsError(w, http.StatusBadRequest, "bad_request")
		return
	}
	// Bound the page BEFORE any stamper call: an oversized page reserves
	// nothing.
	if len(req.Items) > stamper.MaxItemsPerRequest {
		writeStampsError(w, http.StatusRequestEntityTooLarge, "too_many_items")
		return
	}
	items := make([]stamper.Item, len(req.Items))
	for i, it := range req.Items {
		addr, ok := decodeHex32(it.Addr)
		if !ok {
			writeStampsError(w, http.StatusBadRequest, "bad_request")
			return
		}
		id := addr
		if it.ID != "" {
			if id, ok = decodeHex32(it.ID); !ok {
				writeStampsError(w, http.StatusBadRequest, "bad_request")
				return
			}
		}
		items[i] = stamper.Item{Addr: addr, ID: id}
	}

	stamps, err := s.Stamps.StampMany(r.Context(), req.RegistryID, batchID, items)
	if err != nil {
		status, code := mapStampError(err)
		if status == http.StatusServiceUnavailable {
			// The raw error is deliberately NOT logged: it may carry hex
			// addresses, batch IDs, or key-source text. Only the class.
			s.logger().Warn("internal stamps backend failure", "component", "controlplane-internal", "class", "backend")
		}
		writeStampsError(w, status, code)
		return
	}

	out := make([]string, len(stamps))
	for i, raw := range stamps {
		out[i] = base64.StdEncoding.EncodeToString(raw)
	}
	writeJSON(w, http.StatusOK, stampResponse{Stamps: out})
}

// readBoundedBodyLimited is the parameterised sibling of readBoundedBody: it
// enforces a caller-supplied limit and answers with the caller's status/code
// instead of the feed routes' fixed 400. readBoundedBody keeps its existing
// byte-for-byte behaviour for every existing route.
func (s *InternalFeedServer) readBoundedBodyLimited(w http.ResponseWriter, r *http.Request, limit int, status int, code string) ([]byte, bool) {
	if r.ContentLength > int64(limit) {
		_ = r.Body.Close()
		writeStampsError(w, status, code)
		return nil, false
	}
	data, err := io.ReadAll(io.LimitReader(r.Body, int64(limit)+1))
	if err != nil || len(data) > limit {
		writeStampsError(w, status, code)
		return nil, false
	}
	return data, true
}

// mapStampError maps the stamper's stable sentinels to the fixed coarse
// statuses; everything else (SQL, busy timeout, key source, signer, timestamp
// range, context errors) is an unavailable backend failure.
func mapStampError(err error) (int, string) {
	switch {
	case errors.Is(err, stamper.ErrForbidden):
		return http.StatusForbidden, "forbidden"
	case errors.Is(err, stamper.ErrBatchUnknown):
		return http.StatusNotFound, "batch_unknown"
	case errors.Is(err, stamper.ErrBatchExpired):
		return http.StatusGone, "batch_expired"
	case errors.Is(err, stamper.ErrTooManyItems):
		return http.StatusRequestEntityTooLarge, "too_many_items"
	case errors.Is(err, stamper.ErrBucketFull):
		return http.StatusConflict, "bucket_full"
	case errors.Is(err, stamper.ErrIDConflict):
		return http.StatusConflict, "id_conflict"
	default:
		return http.StatusServiceUnavailable, "unavailable"
	}
}

// writeStampsError writes the fixed {"error": "<code>"} body for the stamps
// route; it never carries internal text.
func writeStampsError(w http.ResponseWriter, status int, code string) {
	writeJSON(w, status, map[string]string{"error": code})
}

// decodeHex32 decodes exactly 64 hex characters into 32 bytes. Both hex cases
// are accepted; any other length or non-hex content is rejected.
func decodeHex32(s string) ([32]byte, bool) {
	var out [32]byte
	if len(s) != 64 {
		return out, false
	}
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != 32 {
		return out, false
	}
	copy(out[:], b)
	return out, true
}
