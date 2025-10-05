package main

import (
	"bufio"
	"bytes"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"io"
	"log"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	webSocketOpcodeText  = 0x1
	webSocketOpcodeClose = 0x8
	webSocketOpcodePing  = 0x9
	webSocketOpcodePong  = 0xA
)

const (
	closeStatusNormalClosure uint16 = 1000
	closeStatusGoingAway     uint16 = 1001
	closeStatusProtocolError uint16 = 1002
	closeStatusInternalError uint16 = 1011
)

const (
	pingInterval     = 30 * time.Second
	pongTimeout      = 10 * time.Second
	closeWaitTimeout = 5 * time.Second
)

const (
	pingReasonSendFailure = "ping send failure"
	pingReasonTimeout     = "pong timeout"
)

const (
	outboundQueueSize = 64
	writeWait         = 10 * time.Second
)

const defaultRoom = "lobby"

type WebSocketFrame struct {
	fin           bool
	rsv1          bool
	rsv2          bool
	rsv3          bool
	opcode        int
	mask          bool
	payloadLength int
	maskingKey    [4]byte
	payload       []byte
}

type HTTPRequest struct {
	httpMethod  string
	httpURL     string
	httpVersion string
	headers     map[string]string
}

type connectionContext struct {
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

func newConnectionContext(conn net.Conn, reader *bufio.Reader, writer *bufio.Writer) *connectionContext {
	return &connectionContext{
		conn:   conn,
		reader: reader,
		writer: writer,
		closed: make(chan struct{}),
	}
}

func (c *connectionContext) shutdown() {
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

func (c *connectionContext) isClosing() bool {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	return c.closeSent || c.closeReceived
}

func (c *connectionContext) hasCloseSent() bool {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	return c.closeSent
}

func (c *connectionContext) markCloseSent() {
	c.stateMu.Lock()
	c.closeSent = true
	c.stateMu.Unlock()
}

func (c *connectionContext) markCloseReceived() {
	c.stateMu.Lock()
	c.closeReceived = true
	c.stateMu.Unlock()
}

func (c *connectionContext) expectPong(payload []byte, timeout time.Duration, onTimeout func()) {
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

func (c *connectionContext) handlePong(payload []byte) {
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

func (c *connectionContext) startCloseWaitTimer(duration time.Duration) {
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

func (c *connectionContext) cancelCloseWaitTimer() {
	c.stateMu.Lock()
	if c.closeTimer != nil {
		c.closeTimer.Stop()
		c.closeTimer = nil
	}
	c.stateMu.Unlock()
}

func (c *connectionContext) startPingLoop(interval, timeout time.Duration, onFailure func(string)) {
	if interval <= 0 {
		return
	}
	ticker := time.NewTicker(interval)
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
				c.expectPong(payload, timeout, func() {
					onFailure(pingReasonTimeout)
				})
			case <-c.closed:
				return
			}
		}
	}()
}

type broadcastMessage struct {
	sender  *client
	payload []byte
}

type client struct {
	ctx        *connectionContext
	hub        *hub
	send       chan []byte
	once       sync.Once
	remoteAddr string
	room       string
}

func newClient(ctx *connectionContext, hub *hub, room string) *client {
	return &client{
		ctx:        ctx,
		hub:        hub,
		send:       make(chan []byte, outboundQueueSize),
		remoteAddr: ctx.conn.RemoteAddr().String(),
		room:       room,
	}
}

func (c *client) start() {
	c.ctx.startPingLoop(pingInterval, pongTimeout, func(reason string) {
		log.Printf("ping watchdog triggered (%s) for %s\n", reason, c.remoteAddr)
		if err := sendCloseFrame(c.ctx, closeStatusGoingAway, []byte(reason)); err != nil {
			log.Printf("error sending close frame to %s: %v\n", c.remoteAddr, err)
		}
		c.close()
	})
	go c.writePump()
	c.readPump()
}

func (c *client) readPump() {
	defer c.close()

	for {
		frame, err := getWebSocketFrame(c.ctx.reader)
		if err != nil {
			if !errors.Is(err, io.EOF) {
				log.Printf("error reading websocket frame from %s: %v\n", c.remoteAddr, err)
			}
			return
		}
		if err := validateWebSocketFrame(frame); err != nil {
			log.Printf("invalid websocket frame from %s: %v\n", c.remoteAddr, err)
			if err := sendCloseFrame(c.ctx, closeStatusProtocolError, []byte(err.Error())); err != nil {
				log.Printf("error sending protocol error close to %s: %v\n", c.remoteAddr, err)
			}
			return
		}

		switch frame.opcode {
		case webSocketOpcodeClose:
			c.ctx.markCloseReceived()
			if err := handleCloseHandshake(c.ctx, frame); err != nil {
				log.Printf("error during close handshake with %s: %v\n", c.remoteAddr, err)
			}
			return
		case webSocketOpcodePing:
			if err := handlePing(c.ctx, frame); err != nil {
				log.Printf("error handling ping frame from %s: %v\n", c.remoteAddr, err)
				if err := sendCloseFrame(c.ctx, closeStatusInternalError, []byte(err.Error())); err != nil {
					log.Printf("error sending close after ping failure to %s: %v\n", c.remoteAddr, err)
				}
				return
			}
			continue
		case webSocketOpcodePong:
			c.ctx.handlePong(frame.payload)
			continue
		}

		if c.ctx.isClosing() {
			continue
		}

		if frame.opcode == webSocketOpcodeText {
			command := strings.ToLower(strings.TrimSpace(string(frame.payload)))
			switch command {
			case "ping":
				payload := []byte("manual ping " + strconv.FormatInt(time.Now().UnixNano(), 10))
				if len(payload) > 125 {
					payload = payload[:125]
				}
				if err := sendPingFrame(c.ctx, payload); err != nil {
					log.Printf("error sending manual ping to %s: %v\n", c.remoteAddr, err)
					if err := sendCloseFrame(c.ctx, closeStatusGoingAway, []byte(pingReasonSendFailure)); err != nil {
						log.Printf("error sending close after manual ping failure to %s: %v\n", c.remoteAddr, err)
					}
					return
				}
				c.ctx.expectPong(payload, pongTimeout, func() {
					if err := sendCloseFrame(c.ctx, closeStatusInternalError, []byte(pingReasonTimeout)); err != nil {
						log.Printf("error sending close after manual ping timeout to %s: %v\n", c.remoteAddr, err)
					}
					c.close()
				})
				continue
			case "close":
				if err := sendCloseFrame(c.ctx, closeStatusNormalClosure, []byte("client requested close")); err != nil {
					log.Printf("error sending requested close to %s: %v\n", c.remoteAddr, err)
				}
				return
			}

			payload := append([]byte(nil), frame.payload...)
			select {
			case c.hub.broadcast <- broadcastMessage{sender: c, payload: payload}:
			case <-c.ctx.closed:
				return
			}
		}
	}
}

func (c *client) writePump() {
	for {
		select {
		case msg, ok := <-c.send:
			if !ok {
				return
			}
			if err := sendTextFrame(c.ctx, msg); err != nil {
				log.Printf("error writing to %s: %v\n", c.remoteAddr, err)
				c.close()
				return
			}
		case <-c.ctx.closed:
			return
		}
	}
}

func (c *client) close() {
	c.once.Do(func() {
		c.hub.unregister <- c
	})
}

type hub struct {
	register   chan *client
	unregister chan *client
	broadcast  chan broadcastMessage
	clients    map[*client]struct{}
	rooms      map[string]map[*client]struct{}
}

func newHub() *hub {
	return &hub{
		register:   make(chan *client),
		unregister: make(chan *client),
		broadcast:  make(chan broadcastMessage),
		clients:    make(map[*client]struct{}),
		rooms:      make(map[string]map[*client]struct{}),
	}
}

func (h *hub) run() {
	for {
		select {
		case cl := <-h.register:
			h.clients[cl] = struct{}{}
			if _, ok := h.rooms[cl.room]; !ok {
				h.rooms[cl.room] = make(map[*client]struct{})
			}
			h.rooms[cl.room][cl] = struct{}{}
			log.Printf("client registered: %s room=%s (total: %d room:%d)\n", cl.remoteAddr, cl.room, len(h.clients), len(h.rooms[cl.room]))
		case cl := <-h.unregister:
			if _, ok := h.clients[cl]; ok {
				h.dropClient(cl, "unregister")
			}
		case message := <-h.broadcast:
			h.dispatch(message)
		}
	}
}

func (h *hub) dispatch(msg broadcastMessage) {
	room := msg.sender.room
	roomClients, ok := h.rooms[room]
	if !ok {
		return
	}
	for client := range roomClients {
		select {
		case client.send <- msg.payload:
		default:
			h.dropClient(client, "outbound queue full")
		}
	}
}

func (h *hub) dropClient(client *client, reason string) {
	if _, ok := h.clients[client]; !ok {
		return
	}
	delete(h.clients, client)
	if roomClients, ok := h.rooms[client.room]; ok {
		delete(roomClients, client)
		if len(roomClients) == 0 {
			delete(h.rooms, client.room)
		}
	}
	close(client.send)
	client.ctx.shutdown()
	_ = client.ctx.conn.Close()
	log.Printf("client %s disconnected: %s room=%s (total: %d)\n", client.remoteAddr, reason, client.room, len(h.clients))
}

func main() {
	hub := newHub()
	go hub.run()

	defer log.Println("Program ended")
	log.Println("Starting server on port 8080")
	listener, err := net.Listen("tcp", ":8080")
	if err != nil {
		log.Fatal(err)
	}
	defer listener.Close()
	defer log.Println("Server stopped")
	log.Println("Server started on port 8080")
	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Fatal(err)
		}
		go handleConn(conn, hub)
	}
}

func handleConn(conn net.Conn, hub *hub) {
	remoteAddr := conn.RemoteAddr().String()
	log.Println("New connection established from", remoteAddr)
	reader := bufio.NewReader(conn)
	writer := bufio.NewWriter(conn)

	httpRequest := handleHTTPHandshake(reader)
	if !checkWebsocketConnection(httpRequest) {
		writer.WriteString("HTTP/1.1 400 Bad Request\r\n\r\n")
		writer.Flush()
		log.Println("Websocket connection not detected from", remoteAddr)
		_ = conn.Close()
		return
	}

	log.Println("Websocket connection detected from", remoteAddr)

	accept := calculateWebSocketAccept(httpRequest)
	writer.WriteString("HTTP/1.1 101 Switching Protocols\r\n")
	writer.WriteString("Upgrade: websocket\r\n")
	writer.WriteString("Connection: Upgrade\r\n")
	writer.WriteString("Sec-WebSocket-Accept: " + accept + "\r\n")
	writer.WriteString("\r\n")
	writer.Flush()

	room := roomFromRequest(httpRequest)
	ctx := newConnectionContext(conn, reader, writer)
	client := newClient(ctx, hub, room)

	hub.register <- client
	client.start()

	log.Println("Connection closed from", remoteAddr)
}

func roomFromRequest(req HTTPRequest) string {
	path := req.httpURL
	if path == "" {
		return defaultRoom
	}
	if idx := strings.Index(path, "?"); idx != -1 {
		path = path[:idx]
	}
	path = strings.Trim(path, "/")
	if path == "" {
		return defaultRoom
	}
	segments := strings.Split(path, "/")
	room := strings.TrimSpace(segments[0])
	if room == "" {
		return defaultRoom
	}
	return strings.ToLower(room)
}

func handleHTTPHandshake(reader *bufio.Reader) HTTPRequest {
	fullMessage := ""
	for {
		message, err := reader.ReadString('\n')
		if err == io.EOF {
			return HTTPRequest{}
		} else if err != nil {
			log.Println("error reading handshake:", err)
			return HTTPRequest{}
		}
		fullMessage += message
		if strings.HasSuffix(fullMessage, "\r\n\r\n") {
			break
		}
	}

	log.Println("HTTP request:", fullMessage)

	lines := strings.Split(fullMessage, "\r\n")
	requestLineParts := strings.Split(lines[0], " ")
	if len(requestLineParts) < 3 {
		log.Println("invalid HTTP request line")
		return HTTPRequest{}
	}
	httpMethod := requestLineParts[0]
	httpURL := requestLineParts[1]
	httpVersion := requestLineParts[2]

	headers := make(map[string]string)
	for _, line := range lines[1:] {
		if line == "\r\n" || line == "" {
			break
		}
		header := strings.SplitN(line, ":", 2)
		if len(header) != 2 {
			continue
		}
		headers[strings.TrimSpace(header[0])] = strings.TrimSpace(header[1])
	}

	return HTTPRequest{httpMethod: httpMethod, httpURL: httpURL, httpVersion: httpVersion, headers: headers}
}

func checkWebsocketConnection(httpRequest HTTPRequest) bool {
	if httpRequest.httpMethod != "GET" {
		return false
	}
	if httpRequest.httpVersion != "HTTP/1.1" {
		return false
	}
	if !strings.EqualFold(httpRequest.headers["Upgrade"], "websocket") {
		return false
	}
	if !strings.Contains(strings.ToLower(httpRequest.headers["Connection"]), "upgrade") {
		return false
	}
	if httpRequest.headers["Sec-WebSocket-Key"] == "" {
		return false
	}
	if httpRequest.headers["Sec-WebSocket-Version"] != "13" {
		return false
	}
	return true
}

func calculateWebSocketAccept(httpRequest HTTPRequest) string {
	accept := httpRequest.headers["Sec-WebSocket-Key"] + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
	acceptHash := sha1.Sum([]byte(accept))
	return base64.StdEncoding.EncodeToString(acceptHash[:])
}

func getWebSocketFrame(reader *bufio.Reader) (WebSocketFrame, error) {
	frame := WebSocketFrame{}
	header := make([]byte, 2)
	if _, err := io.ReadFull(reader, header); err != nil {
		return WebSocketFrame{}, err
	}

	frame.fin = (header[0] & 0x80) != 0
	frame.rsv1 = (header[0] & 0x40) != 0
	frame.rsv2 = (header[0] & 0x20) != 0
	frame.rsv3 = (header[0] & 0x10) != 0
	frame.opcode = int(header[0] & 0x0F)
	frame.mask = (header[1] & 0x80) != 0
	frame.payloadLength = int(header[1] & 0x7F)

	switch frame.payloadLength {
	case 126:
		lengthBytes := make([]byte, 2)
		if _, err := io.ReadFull(reader, lengthBytes); err != nil {
			return WebSocketFrame{}, err
		}
		frame.payloadLength = int(binary.BigEndian.Uint16(lengthBytes))
	case 127:
		lengthBytes := make([]byte, 8)
		if _, err := io.ReadFull(reader, lengthBytes); err != nil {
			return WebSocketFrame{}, err
		}
		frame.payloadLength = int(binary.BigEndian.Uint64(lengthBytes))
	}

	if frame.mask {
		if _, err := io.ReadFull(reader, frame.maskingKey[:]); err != nil {
			return WebSocketFrame{}, err
		}
	}

	frame.payload = make([]byte, frame.payloadLength)
	if frame.payloadLength > 0 {
		if _, err := io.ReadFull(reader, frame.payload); err != nil {
			return WebSocketFrame{}, err
		}
	}

	if frame.mask {
		for i := 0; i < frame.payloadLength; i++ {
			frame.payload[i] ^= frame.maskingKey[i%4]
		}
	}

	return frame, nil
}

func validateWebSocketFrame(frame WebSocketFrame) error {
	if !frame.fin {
		return errors.New("fragmented frames are not supported")
	}
	if !frame.mask {
		return errors.New("client frame is not masked")
	}
	if frame.opcode == webSocketOpcodeClose {
		if frame.payloadLength == 1 {
			return errors.New("close frame payload length 1 is invalid")
		}
		if frame.payloadLength > 125 {
			return errors.New("close frame payload exceeds 125 bytes")
		}
	}
	if frame.opcode == webSocketOpcodePing || frame.opcode == webSocketOpcodePong {
		if frame.payloadLength > 125 {
			return errors.New("control frame payload exceeds 125 bytes")
		}
	}
	return nil
}

func handleCloseHandshake(ctx *connectionContext, frame WebSocketFrame) error {
	payload, payloadErr := buildCloseResponsePayload(frame.payload)
	if !ctx.hasCloseSent() {
		closeFrame := WebSocketFrame{
			fin:           true,
			opcode:        webSocketOpcodeClose,
			mask:          false,
			payload:       payload,
			payloadLength: len(payload),
		}
		if err := sendWebSocketFrame(ctx, closeFrame); err != nil {
			return err
		}
		ctx.markCloseSent()
		ctx.startCloseWaitTimer(closeWaitTimeout)
	} else {
		ctx.cancelCloseWaitTimer()
	}
	return payloadErr
}

func handlePing(ctx *connectionContext, frame WebSocketFrame) error {
	payload := append([]byte(nil), frame.payload...)
	pongFrame := WebSocketFrame{
		fin:           true,
		opcode:        webSocketOpcodePong,
		mask:          false,
		payload:       payload,
		payloadLength: len(payload),
	}
	return sendWebSocketFrame(ctx, pongFrame)
}

func sendPingFrame(ctx *connectionContext, payload []byte) error {
	if len(payload) > 125 {
		payload = payload[:125]
	}
	frame := WebSocketFrame{
		fin:           true,
		opcode:        webSocketOpcodePing,
		mask:          false,
		payload:       append([]byte(nil), payload...),
		payloadLength: len(payload),
	}
	return sendWebSocketFrame(ctx, frame)
}

func sendTextFrame(ctx *connectionContext, payload []byte) error {
	frame := WebSocketFrame{
		fin:           true,
		opcode:        webSocketOpcodeText,
		mask:          false,
		payload:       append([]byte(nil), payload...),
		payloadLength: len(payload),
	}
	return sendWebSocketFrame(ctx, frame)
}

func sendCloseFrame(ctx *connectionContext, status uint16, reason []byte) error {
	ctx.stateMu.Lock()
	if ctx.closeSent {
		ctx.stateMu.Unlock()
		return nil
	}
	ctx.closeSent = true
	ctx.stateMu.Unlock()

	reasonLen := len(reason)
	if reasonLen > 123 {
		reasonLen = 123
	}
	payload := make([]byte, 2+reasonLen)
	binary.BigEndian.PutUint16(payload[:2], status)
	copy(payload[2:], reason[:reasonLen])

	frame := WebSocketFrame{
		fin:           true,
		opcode:        webSocketOpcodeClose,
		mask:          false,
		payload:       payload,
		payloadLength: len(payload),
	}
	if err := sendWebSocketFrame(ctx, frame); err != nil {
		return err
	}
	ctx.startCloseWaitTimer(closeWaitTimeout)
	return nil
}

func sendWebSocketFrame(ctx *connectionContext, frame WebSocketFrame) error {
	ctx.writeMu.Lock()
	defer ctx.writeMu.Unlock()

	if err := ctx.conn.SetWriteDeadline(time.Now().Add(writeWait)); err != nil {
		return err
	}

	payloadLength := len(frame.payload)
	headers := make([]byte, 2)
	firstByte := byte(0)
	if frame.fin {
		firstByte |= 0x80
	}
	if frame.rsv1 {
		firstByte |= 0x40
	}
	if frame.rsv2 {
		firstByte |= 0x20
	}
	if frame.rsv3 {
		firstByte |= 0x10
	}
	firstByte |= byte(frame.opcode & 0x0F)
	headers[0] = firstByte

	secondByte := byte(0)
	if frame.mask {
		secondByte |= 0x80
	}

	switch {
	case payloadLength <= 125:
		secondByte |= byte(payloadLength)
		headers[1] = secondByte
		if _, err := ctx.writer.Write(headers); err != nil {
			return err
		}
	case payloadLength <= 65535:
		secondByte |= 126
		headers[1] = secondByte
		if _, err := ctx.writer.Write(headers); err != nil {
			return err
		}
		extended := make([]byte, 2)
		binary.BigEndian.PutUint16(extended, uint16(payloadLength))
		if _, err := ctx.writer.Write(extended); err != nil {
			return err
		}
	default:
		secondByte |= 127
		headers[1] = secondByte
		if _, err := ctx.writer.Write(headers); err != nil {
			return err
		}
		extended := make([]byte, 8)
		binary.BigEndian.PutUint64(extended, uint64(payloadLength))
		if _, err := ctx.writer.Write(extended); err != nil {
			return err
		}
	}

	if frame.mask {
		if _, err := ctx.writer.Write(frame.maskingKey[:]); err != nil {
			return err
		}
	}

	if payloadLength > 0 {
		if _, err := ctx.writer.Write(frame.payload); err != nil {
			return err
		}
	}

	return ctx.writer.Flush()
}

func buildCloseResponsePayload(received []byte) ([]byte, error) {
	switch len(received) {
	case 0:
		payload := make([]byte, 2)
		binary.BigEndian.PutUint16(payload, closeStatusNormalClosure)
		return payload, nil
	case 1:
		payload := make([]byte, 2)
		binary.BigEndian.PutUint16(payload, closeStatusProtocolError)
		return payload, errors.New("close frames cannot carry a single-byte payload")
	default:
		if len(received) > 125 {
			payload := make([]byte, 2)
			binary.BigEndian.PutUint16(payload, closeStatusProtocolError)
			return payload, errors.New("close frame payload exceeds allowed size")
		}
		payload := make([]byte, len(received))
		copy(payload, received)
		return payload, nil
	}
}
