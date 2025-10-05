package main

import (
	"bufio"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"io"
	"log"
	"net"
	"strings"
)

func main() {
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
		go handleConn(conn)
	}
}

func handleConn(conn net.Conn) {
	defer conn.Close() // defer is used to close the connection after the function returns
	defer log.Println("Connection closed from", conn.RemoteAddr())
	log.Println("New connection established from", conn.RemoteAddr())

	reader := bufio.NewReader(conn)
	writer := bufio.NewWriter(conn)

	// Check if the connection is a websocket connection
	httpRequest := handleHTTPHandshake(reader)
	if !checkWebsocketConnection(httpRequest) {
		writer.WriteString("HTTP/1.1 400 Bad Request\r\n\r\n")
		writer.Flush()
		log.Println("Websocket connection not detected from", conn.RemoteAddr())
		return
	}

	log.Println("Websocket connection detected from", conn.RemoteAddr())

	// Send handshake response
	accept := calculateWebSocketAccept(httpRequest)
	writer.WriteString("HTTP/1.1 101 Switching Protocols\r\n")
	writer.WriteString("Upgrade: websocket\r\n")
	writer.WriteString("Connection: Upgrade\r\n")
	writer.WriteString("Sec-WebSocket-Accept: " + accept + "\r\n")
	writer.WriteString("\r\n")
	writer.Flush()

	// Keep connection alive
	for {
		websocketFrame := getWebSocketFrame(reader)
		if !validateWebSocketFrame(websocketFrame) {
			log.Fatal("Invalid websocket frame")
			return
		}
		websocketFrameAnswer := createWebSocketFrameAnswer(websocketFrame)
		sendWebSocketFrame(writer, websocketFrameAnswer)
	}
}

func handleHTTPHandshake(reader *bufio.Reader) HTTPRequest {
	fullMessage := ""
	for {
		message, err := reader.ReadString('\n')
		if err == io.EOF {
			return HTTPRequest{}
		} else if err != nil {
			log.Fatal(err)
			return HTTPRequest{}
		}
		fullMessage += message
		if strings.HasSuffix(fullMessage, "\r\n\r\n") {
			break
		}
	}

	log.Println("HTTP request:", fullMessage)

	lines := strings.Split(fullMessage, "\r\n")
	httpMethod := strings.Split(lines[0], " ")[0]
	httpURL := strings.Split(lines[0], " ")[1]
	httpVersion := strings.Split(lines[0], " ")[2]

	headers := make(map[string]string)
	for _, line := range lines[1:] {
		if line == "\r\n" || line == "" {
			break
		}
		header := strings.Split(line, ": ")
		headers[header[0]] = header[1]
	}

	return HTTPRequest{httpMethod: httpMethod, httpURL: httpURL, httpVersion: httpVersion, headers: headers}
}

type HTTPRequest struct {
	httpMethod  string
	httpURL     string
	httpVersion string
	headers     map[string]string
}

func checkWebsocketConnection(httpRequest HTTPRequest) bool {
	if httpRequest.httpMethod != "GET" {
		return false
	}
	if httpRequest.httpVersion != "HTTP/1.1" {
		return false
	}
	if httpRequest.headers["Upgrade"] != "websocket" {
		return false
	}
	if httpRequest.headers["Connection"] != "Upgrade" {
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
	accept_hash := sha1.Sum([]byte(accept))
	return base64.StdEncoding.EncodeToString(accept_hash[:])
}

type WebSocketFrame struct {
	fin           bool // 1 bit => 1 es que es el ultimo frame de la secuencia; 0 es que hay mas frames
	rsv1          bool
	rsv2          bool
	rsv3          bool
	opcode        int
	mask          bool    // 1 bit => cliente->servidor = 1; servidor->cliente = 0;
	payloadLength int     // 7 bits => 0-125: payloadLength; 126: 16 bits; 127: 64 bits
	maskingKey    [4]byte // Solo si mask = 1; 4 bytes => 32 bits
	payload       []byte  // Enmascarado si mask = 1
}

func getWebSocketFrame(reader *bufio.Reader) WebSocketFrame {
	frame := WebSocketFrame{}
	websocketFrameBytes := make([]byte, 2)
	_, err := reader.Read(websocketFrameBytes)
	if err != nil {
		log.Fatal(err)
		return WebSocketFrame{}
	}

	frame.fin = (websocketFrameBytes[0] & 0x80) != 0
	frame.rsv1 = (websocketFrameBytes[0] & 0x40) != 0
	frame.rsv2 = (websocketFrameBytes[0] & 0x20) != 0
	frame.rsv3 = (websocketFrameBytes[0] & 0x10) != 0
	frame.opcode = int(websocketFrameBytes[0] & 0x0F)
	frame.mask = (websocketFrameBytes[1] & 0x80) != 0
	frame.payloadLength = int(websocketFrameBytes[1] & 0x7F)

	switch frame.payloadLength {
	case 126:
		payloadLengthBytes := make([]byte, 2)
		_, err := reader.Read(payloadLengthBytes)
		if err != nil {
			log.Fatal(err)
			return WebSocketFrame{}
		}
		frame.payloadLength = int(binary.BigEndian.Uint16(payloadLengthBytes))
	case 127:
		payloadLengthBytes := make([]byte, 8)
		_, err := reader.Read(payloadLengthBytes)
		if err != nil {
			log.Fatal(err)
			return WebSocketFrame{}
		}
		frame.payloadLength = int(binary.BigEndian.Uint64(payloadLengthBytes))
	}

	if frame.mask {
		maskingKeyBytes := make([]byte, 4)
		_, err = reader.Read(maskingKeyBytes)
		frame.maskingKey = [4]byte{maskingKeyBytes[0], maskingKeyBytes[1], maskingKeyBytes[2], maskingKeyBytes[3]}
		if err != nil {
			log.Fatal(err)
			return WebSocketFrame{}
		}
	}
	frame.payload = make([]byte, frame.payloadLength)
	_, err = reader.Read(frame.payload)
	if err != nil {
		log.Fatal(err)
		return WebSocketFrame{}
	}

	if frame.mask {
		for i := 0; i < frame.payloadLength; i++ {
			frame.payload[i] = frame.payload[i] ^ frame.maskingKey[i%4]
		}
	}
	return frame
}

func validateWebSocketFrame(frame WebSocketFrame) bool {
	if !frame.fin {
		return false
	}
	return true
}

func createWebSocketFrameAnswer(websocketFrame WebSocketFrame) WebSocketFrame {
	frame := WebSocketFrame{}
	frame.fin = true
	frame.rsv1 = false
	frame.rsv2 = false
	frame.rsv3 = false
	frame.opcode = websocketFrame.opcode
	frame.mask = false
	frame.payloadLength = websocketFrame.payloadLength
	frame.payload = websocketFrame.payload
	return frame
}

func sendWebSocketFrame(writer *bufio.Writer, frame WebSocketFrame) {
	websocketFrameBytes := make([]byte, 2)
	tempByte := byte(0)
	if frame.fin {
		tempByte |= 0x80
	}
	if frame.rsv1 {
		tempByte |= 0x40
	}
	if frame.rsv2 {
		tempByte |= 0x20
	}
	if frame.rsv3 {
		tempByte |= 0x10
	}
	tempByte |= byte(frame.opcode)
	websocketFrameBytes[0] = tempByte
	
	// Second byte
	tempByte = byte(0)
	if frame.mask {
		tempByte |= 0x80
	}
	if frame.payloadLength > 125 {
		if frame.payloadLength > 65535 {
			tempByte |= 0x7F
			payloadLengthBytes := make([]byte, 8)
			binary.BigEndian.PutUint64(payloadLengthBytes, uint64(frame.payloadLength))
			websocketFrameBytes = append(websocketFrameBytes, payloadLengthBytes...)

		} else {
			tempByte |= 0x7E
			payloadLengthBytes := make([]byte, 2)
			binary.BigEndian.PutUint16(payloadLengthBytes, uint16(frame.payloadLength))
			websocketFrameBytes = append(websocketFrameBytes, payloadLengthBytes...)
		}
	} else {
		tempByte |= byte(frame.payloadLength)
	}
	websocketFrameBytes[1] = tempByte

	if frame.mask {
		websocketFrameBytes = append(websocketFrameBytes, frame.maskingKey[:]...)
	}
	if frame.mask {
		for i := 0; i < frame.payloadLength; i++ {
			frame.payload[i] = frame.payload[i] ^ frame.maskingKey[i%4]
		}
	}
	websocketFrameBytes = append(websocketFrameBytes, frame.payload...)

	writer.Write(websocketFrameBytes)

	writer.Flush()
}