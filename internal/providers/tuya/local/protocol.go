package local

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"encoding/json"
	"hash/crc32"
	"strconv"
)

// Wire reference: TinyTuya 1.20.0, core/XenonDevice.py (default DP_QUERY)
// and core/message_helper.py (55AA format). Only the 3.3 query/response
// subset: AES-128-ECB with PKCS#7 padding, no version header on the query.
const (
	MaxFrameSize = 64 << 10
	prefix       = 0x55aa
	suffix       = 0xaa55
	sequence     = 1 // one query per exchange
	dpQuery      = 0x0a
	header       = 16
	trailer      = 8
)

func statusQuery(block cipher.Block, id string, unix int64) []byte {
	data, _ := json.Marshal(struct {
		Gateway string `json:"gwId"`
		Device  string `json:"devId"`
		User    string `json:"uid"`
		Time    string `json:"t"`
	}{id, id, id, strconv.FormatInt(unix, 10)})
	padding := aes.BlockSize - len(data)%aes.BlockSize
	data = append(data, bytes.Repeat([]byte{byte(padding)}, padding)...)
	be := binary.BigEndian
	frame := make([]byte, header+len(data)+trailer)
	be.PutUint32(frame, prefix)
	be.PutUint32(frame[4:], sequence)
	be.PutUint32(frame[8:], dpQuery)
	be.PutUint32(frame[12:], uint32(len(data)+trailer))
	for i := 0; i < len(data); i += aes.BlockSize {
		block.Encrypt(frame[header+i:], data[i:])
	}
	end := header + len(data)
	be.PutUint32(frame[end:], crc32.ChecksumIEEE(frame[:end]))
	be.PutUint32(frame[end+4:], suffix)
	return frame
}

func statusPayload(block cipher.Block, frame []byte) ([]byte, bool) {
	if len(frame) < header+4+aes.BlockSize+trailer || len(frame) > MaxFrameSize {
		return nil, false
	}
	be := binary.BigEndian
	end := len(frame) - trailer
	if be.Uint32(frame) != prefix || be.Uint32(frame[4:]) != sequence || be.Uint32(frame[8:]) != dpQuery ||
		be.Uint32(frame[12:]) != uint32(len(frame)-header) || be.Uint32(frame[header:]) != 0 ||
		be.Uint32(frame[end+4:]) != suffix || be.Uint32(frame[end:]) != crc32.ChecksumIEEE(frame[:end]) {
		return nil, false
	}
	data := frame[header+4 : end]
	// Some devices include the 15-byte version header on replies.
	if len(data)%aes.BlockSize == 15 {
		if !bytes.HasPrefix(data, []byte("3.3\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00")) {
			return nil, false
		}
		data = data[15:]
	}
	if len(data)%aes.BlockSize != 0 {
		return nil, false
	}
	plain := make([]byte, len(data))
	for i := 0; i < len(data); i += aes.BlockSize {
		block.Decrypt(plain[i:], data[i:])
	}
	pad := int(plain[len(plain)-1])
	if pad == 0 || pad > aes.BlockSize || !bytes.Equal(plain[len(plain)-pad:], bytes.Repeat([]byte{byte(pad)}, pad)) {
		return nil, false
	}
	return plain[:len(plain)-pad], true
}
