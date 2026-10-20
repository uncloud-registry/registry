package chain

import (
	"math/big"
	"testing"

	"github.com/ethereum/go-ethereum/common"
)

func TestTask45Fix1DecodeApproveRejectsWrongSelector(t *testing.T) {
	data, err := EncodeApprove(common.HexToAddress("0x1111111111111111111111111111111111111111"), big.NewInt(7))
	if err != nil {
		t.Fatalf("encode approve: %v", err)
	}
	data[0], data[1], data[2], data[3] = 0xde, 0xad, 0xbe, 0xef
	if _, _, err := DecodeApprove(data); err == nil {
		t.Fatal("DecodeApprove accepted calldata with a non-approve selector")
	}
}

func TestTask45Fix1DecodeCreateBatchRejectsWrongSelector(t *testing.T) {
	var nonce [32]byte
	data, err := EncodeCreateBatch(common.HexToAddress("0x1111111111111111111111111111111111111111"),
		big.NewInt(7), 20, 16, nonce, true)
	if err != nil {
		t.Fatalf("encode create: %v", err)
	}
	data[0], data[1], data[2], data[3] = 0xde, 0xad, 0xbe, 0xef
	if _, _, _, _, _, _, err := DecodeCreateBatch(data); err == nil {
		t.Fatal("DecodeCreateBatch accepted calldata with a non-createBatch selector")
	}
}
