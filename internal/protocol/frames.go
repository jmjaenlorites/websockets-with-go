package protocol

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
)

const (
	OpcodeText  = 0x1
	OpcodeClose = 0x8
	OpcodePing  = 0x9
	OpcodePong  = 0xA
)

const (
	CloseStatusNormalClosure uint16 = 1000
	CloseStatusGoingAway     uint16 = 1001
	CloseStatusProtocolError uint16 = 1002
	CloseStatusInternalError uint16 = 1011
)

const DefaultRoom = "lobby"

type WebSocketFrame struct {
	Fin           bool
	RSV1          bool
	RSV2          bool
	RSV3          bool
	Opcode        int
	Mask          bool
	PayloadLength int
	MaskingKey    [4]byte
	Payload       []byte
}

func GetWebSocketFrame(reader *bufio.Reader) (WebSocketFrame, error) {
	frame := WebSocketFrame{}
	header := make([]byte, 2)
	if _, err := io.ReadFull(reader, header); err != nil {
		return WebSocketFrame{}, err
	}

	frame.Fin = (header[0] & 0x80) != 0
	frame.RSV1 = (header[0] & 0x40) != 0
	frame.RSV2 = (header[0] & 0x20) != 0
	frame.RSV3 = (header[0] & 0x10) != 0
	frame.Opcode = int(header[0] & 0x0F)
	frame.Mask = (header[1] & 0x80) != 0
	frame.PayloadLength = int(header[1] & 0x7F)

	switch frame.PayloadLength {
	case 126:
		lengthBytes := make([]byte, 2)
		if _, err := io.ReadFull(reader, lengthBytes); err != nil {
			return WebSocketFrame{}, err
		}
		frame.PayloadLength = int(binary.BigEndian.Uint16(lengthBytes))
	case 127:
		lengthBytes := make([]byte, 8)
		if _, err := io.ReadFull(reader, lengthBytes); err != nil {
			return WebSocketFrame{}, err
		}
		frame.PayloadLength = int(binary.BigEndian.Uint64(lengthBytes))
	}

	if frame.Mask {
		if _, err := io.ReadFull(reader, frame.MaskingKey[:]); err != nil {
			return WebSocketFrame{}, err
		}
	}

	frame.Payload = make([]byte, frame.PayloadLength)
	if frame.PayloadLength > 0 {
		if _, err := io.ReadFull(reader, frame.Payload); err != nil {
			return WebSocketFrame{}, err
		}
	}

	if frame.Mask {
		for i := 0; i < frame.PayloadLength; i++ {
			frame.Payload[i] ^= frame.MaskingKey[i%4]
		}
	}

	return frame, nil
}

func ValidateWebSocketFrame(frame WebSocketFrame) error {
	if !frame.Fin {
		return errors.New("fragmented frames are not supported")
	}
	if !frame.Mask {
		return errors.New("client frame is not masked")
	}
	if frame.Opcode == OpcodeClose {
		if frame.PayloadLength == 1 {
			return errors.New("close frame payload length 1 is invalid")
		}
		if frame.PayloadLength > 125 {
			return errors.New("close frame payload exceeds 125 bytes")
		}
	}
	if frame.Opcode == OpcodePing || frame.Opcode == OpcodePong {
		if frame.PayloadLength > 125 {
			return errors.New("control frame payload exceeds 125 bytes")
		}
	}
	return nil
}

func BuildCloseResponsePayload(received []byte) ([]byte, error) {
	switch len(received) {
	case 0:
		payload := make([]byte, 2)
		binary.BigEndian.PutUint16(payload, CloseStatusNormalClosure)
		return payload, nil
	case 1:
		payload := make([]byte, 2)
		binary.BigEndian.PutUint16(payload, CloseStatusProtocolError)
		return payload, errors.New("close frames cannot carry a single-byte payload")
	default:
		if len(received) > 125 {
			payload := make([]byte, 2)
			binary.BigEndian.PutUint16(payload, CloseStatusProtocolError)
			return payload, errors.New("close frame payload exceeds allowed size")
		}
		payload := make([]byte, len(received))
		copy(payload, received)
		return payload, nil
	}
}
