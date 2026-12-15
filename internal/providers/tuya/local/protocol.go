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

// Wire reference: TinyTuya 1.20.0, core/XenonDevice.py and core/message_helper.py.
// 3.3 uses AES-128-ECB with PKCS#7 padding. CONTROL, unlike DP_QUERY,
// carries a cleartext version header before the ciphertext.
const (
	MaxFrameSize  = 64 << 10
	prefix        = 0x55aa
	suffix        = 0xaa55
	sequence      = 1 // one request per exchange
	control       = 0x07
	versionHeader = "3.3\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00"
	dpQuery       = 0x0a
	header        = 16
	trailer       = 8
)

func statusQuery(block cipher.Block, id string, unix int64) []byte {
	data, _ := json.Marshal(struct {
		Gateway string `json:"gwId"`
		Device  string `json:"devId"`
		User    string `json:"uid"`
		Time    string `json:"t"`
	}{id, id, id, strconv.FormatInt(unix, 10)})
	return request(block, dpQuery, data)
}

func controlRequest(block cipher.Block, id string, unix int64, channel uint8, value bool) []byte {
	data, _ := json.Marshal(struct {
		Device string         `json:"devId"`
		User   string         `json:"uid"`
		Time   string         `json:"t"`
		DPS    map[uint8]bool `json:"dps"`
	}{id, id, strconv.FormatInt(unix, 10), map[uint8]bool{channel: value}})
	return request(block, control, data)
}

func request(block cipher.Block, command uint32, data []byte) []byte {
	var version string
	if command == control {
		version = versionHeader
	}
	padding := aes.BlockSize - len(data)%aes.BlockSize
	data = append(data, bytes.Repeat([]byte{byte(padding)}, padding)...)
	be := binary.BigEndian
	start := header + len(version)
	end := start + len(data)
	frame := make([]byte, end+trailer)
	be.PutUint32(frame, prefix)
	be.PutUint32(frame[4:], sequence)
	be.PutUint32(frame[8:], command)
	be.PutUint32(frame[12:], uint32(len(frame)-header))
	copy(frame[header:], version)
	for i := 0; i < len(data); i += aes.BlockSize {
		block.Encrypt(frame[start+i:], data[i:])
	}
	be.PutUint32(frame[end:], crc32.ChecksumIEEE(frame[:end]))
	be.PutUint32(frame[end+4:], suffix)
	return frame
}

func responsePayload(block cipher.Block, frame []byte, command uint32) ([]byte, bool) {
	if len(frame) < header+4+trailer || len(frame) > MaxFrameSize {
		return nil, false
	}
	be := binary.BigEndian
	end := len(frame) - trailer
	if be.Uint32(frame) != prefix || be.Uint32(frame[4:]) != sequence || be.Uint32(frame[8:]) != command ||
		be.Uint32(frame[12:]) != uint32(len(frame)-header) || be.Uint32(frame[header:]) != 0 ||
		be.Uint32(frame[end+4:]) != suffix || be.Uint32(frame[end:]) != crc32.ChecksumIEEE(frame[:end]) {
		return nil, false
	}
	data := frame[header+4 : end]
	if command == control && len(data) == 0 {
		return nil, true // empty success ACK
	}
	// Some devices include the 15-byte version header on replies.
	if len(data)%aes.BlockSize == len(versionHeader) {
		if !bytes.HasPrefix(data, []byte(versionHeader)) {
			return nil, false
		}
		data = data[len(versionHeader):]
	}
	if len(data) == 0 || len(data)%aes.BlockSize != 0 {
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
