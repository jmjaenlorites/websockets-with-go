package protocol

import (
	"bufio"
	"crypto/sha1"
	"encoding/base64"
	"io"
	"log"
	"strings"
)

type HTTPRequest struct {
	Method  string
	URL     string
	Version string
	Headers map[string]string
}

func HandleHTTPHandshake(reader *bufio.Reader) HTTPRequest {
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
	method := requestLineParts[0]
	url := requestLineParts[1]
	version := requestLineParts[2]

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

	return HTTPRequest{Method: method, URL: url, Version: version, Headers: headers}
}

func CheckWebsocketConnection(req HTTPRequest) bool {
	if req.Method != "GET" {
		return false
	}
	if req.Version != "HTTP/1.1" {
		return false
	}
	if !strings.EqualFold(req.Headers["Upgrade"], "websocket") {
		return false
	}
	if !strings.Contains(strings.ToLower(req.Headers["Connection"]), "upgrade") {
		return false
	}
	if req.Headers["Sec-WebSocket-Key"] == "" {
		return false
	}
	if req.Headers["Sec-WebSocket-Version"] != "13" {
		return false
	}
	return true
}

func CalculateWebSocketAccept(req HTTPRequest) string {
	accept := req.Headers["Sec-WebSocket-Key"] + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
	acceptHash := sha1.Sum([]byte(accept))
	return base64.StdEncoding.EncodeToString(acceptHash[:])
}

func RoomFromRequest(req HTTPRequest) string {
	path := req.URL
	if path == "" {
		return DefaultRoom
	}
	if idx := strings.Index(path, "?"); idx != -1 {
		path = path[:idx]
	}
	path = strings.Trim(path, "/")
	if path == "" {
		return DefaultRoom
	}
	segments := strings.Split(path, "/")
	room := strings.TrimSpace(segments[0])
	if room == "" {
		return DefaultRoom
	}
	return strings.ToLower(room)
}
