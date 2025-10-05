package hub

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"net"
	"strconv"
	"sync"
	"time"

	"websockets-with-go/internal/protocol"
)

type Connection struct {
	conn   net.Conn
	reader *bufio.Reader
	writer *bufio.Writer

	writeMu sync.Mutex

	stateMu         sync.Mutex
	closeSent       bool
	closeReceived   bool
	awaitingPong    bool
	lastPingPayload []byte

	closed    chan struct{}
	closeOnce sync.Once

	pongTimer  *time.Timer
	closeTimer *time.Timer
}

func NewConnection(conn net.Conn, reader *bufio.Reader, writer *bufio.Writer) *Connection {
	return &Connection{
		conn:   conn,
		reader: reader,
		writer: writer,
		closed: make(chan struct{}),
	}
}

func (c *Connection) shutdown() {
	c.closeOnce.Do(func() {
		c.stateMu.Lock()
		if c.pongTimer != nil {
			c.pongTimer.Stop()
			c.pongTimer = nil
		}
		if c.closeTimer != nil {
			c.closeTimer.Stop()
			c.closeTimer = nil
		}
		c.stateMu.Unlock()
		close(c.closed)
	})
}

func (c *Connection) isClosing() bool {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	return c.closeSent || c.closeReceived
}

func (c *Connection) hasCloseSent() bool {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	return c.closeSent
}

func (c *Connection) markCloseSent() {
	c.stateMu.Lock()
	c.closeSent = true
	c.stateMu.Unlock()
}

func (c *Connection) markCloseReceived() {
	c.stateMu.Lock()
	c.closeReceived = true
	c.stateMu.Unlock()
}

func (c *Connection) expectPong(payload []byte, timeout time.Duration, onTimeout func()) {
	if timeout <= 0 {
		return
	}
	c.stateMu.Lock()
	c.awaitingPong = true
	c.lastPingPayload = append(c.lastPingPayload[:0], payload...)
	if c.pongTimer != nil {
		c.pongTimer.Stop()
	}
	c.pongTimer = time.AfterFunc(timeout, onTimeout)
	c.stateMu.Unlock()
}

func (c *Connection) handlePong(payload []byte) {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if !c.awaitingPong {
		return
	}
	if len(c.lastPingPayload) == 0 || bytes.Equal(payload, c.lastPingPayload) {
		c.awaitingPong = false
		c.lastPingPayload = c.lastPingPayload[:0]
		if c.pongTimer != nil {
			c.pongTimer.Stop()
			c.pongTimer = nil
		}
	}
}

func (c *Connection) startCloseWaitTimer(duration time.Duration) {
	if duration <= 0 {
		return
	}
	c.stateMu.Lock()
	if c.closeTimer != nil {
		c.closeTimer.Stop()
	}
	c.closeTimer = time.AfterFunc(duration, func() {
		_ = c.conn.Close()
		c.shutdown()
	})
	c.stateMu.Unlock()
}

func (c *Connection) cancelCloseWaitTimer() {
	c.stateMu.Lock()
	if c.closeTimer != nil {
		c.closeTimer.Stop()
		c.closeTimer = nil
	}
	c.stateMu.Unlock()
}

func (c *Connection) startPingLoop(onFailure func(string)) {
	ticker := time.NewTicker(pingInterval)
	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				if c.isClosing() {
					continue
				}
				payload := []byte(strconv.FormatInt(time.Now().UnixNano(), 10))
				if len(payload) > 125 {
					payload = payload[:125]
				}
				if err := sendPingFrame(c, payload); err != nil {
					onFailure(pingReasonSendFailure)
					return
				}
				c.expectPong(payload, pongTimeout, func() {
					onFailure(pingReasonTimeout)
				})
			case <-c.closed:
				return
			}
		}
	}()
}

func writeFrame(c *Connection, frame protocol.WebSocketFrame) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	if err := c.conn.SetWriteDeadline(time.Now().Add(writeWait)); err != nil {
		return err
	}

	payloadLength := len(frame.Payload)
	headers := make([]byte, 2)
	firstByte := byte(0)
	if frame.Fin {
		firstByte |= 0x80
	}
	if frame.RSV1 {
		firstByte |= 0x40
	}
	if frame.RSV2 {
		firstByte |= 0x20
	}
	if frame.RSV3 {
		firstByte |= 0x10
	}
	firstByte |= byte(frame.Opcode & 0x0F)
	headers[0] = firstByte

	secondByte := byte(0)
	if frame.Mask {
		secondByte |= 0x80
	}

	switch {
	case payloadLength <= 125:
		secondByte |= byte(payloadLength)
		headers[1] = secondByte
		if _, err := c.writer.Write(headers); err != nil {
			return err
		}
	case payloadLength <= 65535:
		secondByte |= 126
		headers[1] = secondByte
		if _, err := c.writer.Write(headers); err != nil {
			return err
		}
		extended := make([]byte, 2)
		binary.BigEndian.PutUint16(extended, uint16(payloadLength))
		if _, err := c.writer.Write(extended); err != nil {
			return err
		}
	default:
		secondByte |= 127
		headers[1] = secondByte
		if _, err := c.writer.Write(headers); err != nil {
			return err
		}
		extended := make([]byte, 8)
		binary.BigEndian.PutUint64(extended, uint64(payloadLength))
		if _, err := c.writer.Write(extended); err != nil {
			return err
		}
	}

	if frame.Mask {
		if _, err := c.writer.Write(frame.MaskingKey[:]); err != nil {
			return err
		}
	}

	if payloadLength > 0 {
		if _, err := c.writer.Write(frame.Payload); err != nil {
			return err
		}
	}

	return c.writer.Flush()
}

func sendPingFrame(c *Connection, payload []byte) error {
	if len(payload) > 125 {
		payload = payload[:125]
	}
	frame := protocol.WebSocketFrame{
		Fin:           true,
		Opcode:        protocol.OpcodePing,
		Payload:       append([]byte(nil), payload...),
		PayloadLength: len(payload),
	}
	return writeFrame(c, frame)
}

func sendTextFrame(c *Connection, payload []byte) error {
	frame := protocol.WebSocketFrame{
		Fin:           true,
		Opcode:        protocol.OpcodeText,
		Payload:       append([]byte(nil), payload...),
		PayloadLength: len(payload),
	}
	return writeFrame(c, frame)
}

func sendCloseFrame(c *Connection, status uint16, reason []byte) error {
	c.stateMu.Lock()
	if c.closeSent {
		c.stateMu.Unlock()
		return nil
	}
	c.closeSent = true
	c.stateMu.Unlock()

	reasonLen := len(reason)
	if reasonLen > 123 {
		reasonLen = 123
	}
	payload := make([]byte, 2+reasonLen)
	binary.BigEndian.PutUint16(payload[:2], status)
	copy(payload[2:], reason[:reasonLen])

	frame := protocol.WebSocketFrame{
		Fin:           true,
		Opcode:        protocol.OpcodeClose,
		Payload:       payload,
		PayloadLength: len(payload),
	}
	if err := writeFrame(c, frame); err != nil {
		return err
	}
	c.startCloseWaitTimer(closeWaitTimeout)
	return nil
}

func handlePing(c *Connection, frame protocol.WebSocketFrame) error {
	payload := append([]byte(nil), frame.Payload...)
	pong := protocol.WebSocketFrame{
		Fin:           true,
		Opcode:        protocol.OpcodePong,
		Payload:       payload,
		PayloadLength: len(payload),
	}
	return writeFrame(c, pong)
}

func handleCloseHandshake(c *Connection, frame protocol.WebSocketFrame) error {
	payload, payloadErr := protocol.BuildCloseResponsePayload(frame.Payload)
	if !c.hasCloseSent() {
		closeFrame := protocol.WebSocketFrame{
			Fin:           true,
			Opcode:        protocol.OpcodeClose,
			Payload:       payload,
			PayloadLength: len(payload),
		}
		if err := writeFrame(c, closeFrame); err != nil {
			return err
		}
		c.markCloseSent()
		c.startCloseWaitTimer(closeWaitTimeout)
	} else {
		c.cancelCloseWaitTimer()
	}
	return payloadErr
}
