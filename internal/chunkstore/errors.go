package chunkstore

import "errors"

var (
	ErrPermanent   = errors.New("chunkstore: permanent gateway error")
	ErrUnavailable = errors.New("chunkstore: gateway unavailable")
)
