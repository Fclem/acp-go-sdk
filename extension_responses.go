package acp

import (
	"bytes"
	"encoding/json"
	"strings"
	"time"
	"unicode/utf8"
)

type boundedExtensionReply struct {
	result   json.RawMessage
	err      *RequestError
	observed time.Time
}

func (r *BoundedExtensionRequest) publishReply(reply boundedExtensionReply, terminal bool) {
	r.replyMu.Lock()
	defer r.replyMu.Unlock()
	reply.observed = time.Now()
	r.replies <- reply
	if terminal {
		close(r.replies)
	}
}

func (c *Connection) handleBoundedResponse(line []byte) bool {
	r := c.findBoundedResponse(line)
	if r == nil {
		return false
	}
	fields, valid := strictResponseFields(line, "id", "jsonrpc", "method", "params", "result", "error")
	// Requests and responses have separate ID namespaces. An inbound call may
	// use the same ID; only an envelope carrying both shapes is ambiguous.
	var method string
	if json.Unmarshal(fields["method"], &method) == nil &&
		method != "" && fields["result"] == nil && fields["error"] == nil {
		return false
	}
	if valid && line[len(line)-1] == '\n' && utf8.Valid(line) {
		if reply, ok := decodeBoundedResponse(fields, r.id); ok {
			if r.retireResponse() {
				r.publishReply(reply, true)
			}
			return true
		}
	}

	// Only one invalid reply is reported. It proves neither admission nor
	// non-admission, so leave space and correlation for a valid late reply.
	if !r.invalidReported {
		r.invalidReported = true
		r.publishReply(boundedExtensionReply{err: NewInternalError(map[string]any{"error": "invalid JSON-RPC extension response"})}, false)
	}
	return true
}

// Inspect ID occurrences before legacy last-wins dispatch, without decoding
// unrelated payloads. This only finds candidates; strictResponseFields
// validates matched frames before they can settle a request.
func (c *Connection) findBoundedResponse(line []byte) *BoundedExtensionRequest {
	line = bytes.TrimLeft(line, " \t\r\n")
	if len(line) == 0 || line[0] != '{' {
		return nil
	}
	line = line[1:]
	for {
		line = bytes.TrimLeft(line, " \t\r\n")
		if len(line) == 0 || line[0] != '"' {
			return nil
		}
		end := jsonStringEnd(line)
		if end == 0 {
			return nil
		}
		key := line[:end]
		line = bytes.TrimLeft(line[end:], " \t\r\n")
		hasColon := len(line) != 0 && line[0] == ':'
		if hasColon {
			line = bytes.TrimLeft(line[1:], " \t\r\n")
		}
		// If the colon is missing, skip the value to recover a later ID.
		// Never correlate on a key that lacks its own colon.
		if hasColon && isResponseIDKey(key) {
			if id, err := canonicalJSONRPCIDKey(numericResponseIDToken(line)); err == nil {
				c.mu.Lock()
				r := c.pendingBounded[id]
				c.mu.Unlock()
				if r != nil {
					return r
				}
			}
		}
		end = jsonFieldEnd(line)
		if end == 0 || end == len(line) {
			return nil
		}
		switch line[end] {
		case ',':
			line = line[end+1:]
		case '"': // Candidate member after a missing comma.
			line = line[end:]
		default:
			return nil
		}
	}
}

// Outbound bounded IDs are numeric. Read the number independently of the
// following object separator so a missing comma doesn't hide correlation.
func numericResponseIDToken(raw []byte) []byte {
	for i, b := range raw {
		if (b < '0' || b > '9') && b != '-' && b != '+' && b != '.' && b != 'e' && b != 'E' {
			return raw[:i]
		}
	}
	return raw
}

func isResponseIDKey(key []byte) bool {
	if len(key) == 4 && (key[1] == 'i' || key[1] == 'I') && (key[2] == 'd' || key[2] == 'D') {
		return true
	}
	// Each byte of "id" can be encoded as a six-byte Unicode escape.
	if len(key) <= 14 && bytes.IndexByte(key, '\\') >= 0 {
		var decoded string
		return json.Unmarshal(key, &decoded) == nil && strings.EqualFold(decoded, "id")
	}
	return false
}

// jsonStringEnd returns the index after a closing quote, or zero if absent.
// The caller has already checked the opening quote.
func jsonStringEnd(raw []byte) int {
	for i := 1; i < len(raw); i++ {
		switch raw[i] {
		case '\\':
			i++
		case '"':
			return i + 1
		}
	}
	return 0
}

// jsonFieldEnd scans to the next top-level comma or object close. A quoted
// token after a complete value also marks a candidate member boundary;
// strictResponseFields still rejects the missing comma.
func jsonFieldEnd(raw []byte) int {
	depth := 0
	for i := 0; i < len(raw); i++ {
		switch raw[i] {
		case '"':
			if depth == 0 && i != 0 {
				// This is either the next member or an invalid value.
				// Don't rescan the prefix again at later quotes.
				if json.Valid(raw[:i]) {
					return i
				}
				return 0
			}
			n := jsonStringEnd(raw[i:])
			if n == 0 {
				return 0
			}
			i += n - 1
		case '{', '[':
			depth++
		case '}':
			if depth == 0 {
				return i
			}
			depth--
		case ']':
			if depth == 0 {
				return 0
			}
			depth--
		case ',':
			if depth == 0 {
				return i
			}
		}
	}
	return len(raw)
}

func decodeBoundedResponse(fields map[string]json.RawMessage, id string) (boundedExtensionReply, bool) {
	var blank boundedExtensionReply
	idKey, err := canonicalJSONRPCIDKey(fields["id"])
	if err != nil || idKey != id || fields["method"] != nil || fields["params"] != nil {
		return blank, false
	}
	var version string
	if json.Unmarshal(fields["jsonrpc"], &version) != nil || version != "2.0" {
		return blank, false
	}
	result, failure := fields["result"], fields["error"]
	if (result == nil) == (failure == nil) {
		return blank, false
	}
	if result != nil {
		return boundedExtensionReply{result: result}, true
	}
	errorFields, valid := strictResponseFields(failure, "code", "message", "data")
	if !valid {
		return blank, false
	}
	var code *int
	var message *string
	if json.Unmarshal(errorFields["code"], &code) != nil || code == nil ||
		json.Unmarshal(errorFields["message"], &message) != nil || message == nil {
		return blank, false
	}
	var data any
	if raw := errorFields["data"]; raw != nil && decodeOpaqueJSONField(raw, &data) != nil {
		return blank, false
	}
	return boundedExtensionReply{err: &RequestError{
		Code: *code, Message: *message, Data: data, remoteResponse: true,
	}}, true
}

// Keep field presence and duplicates instead of accepting encoding/json's
// case-insensitive keys and last-wins semantics for bounded replies.
func strictResponseFields(raw []byte, reserved ...string) (map[string]json.RawMessage, bool) {
	d := json.NewDecoder(bytes.NewReader(raw))
	if token, err := d.Token(); err != nil || token != json.Delim('{') {
		return nil, false
	}
	valid := true
	fields := make(map[string]json.RawMessage)
	for d.More() {
		token, err := d.Token()
		if err != nil {
			return fields, false
		}
		name, ok := token.(string)
		var value json.RawMessage
		if !ok || d.Decode(&value) != nil {
			return fields, false
		}
		for _, field := range reserved {
			if name == field {
				break
			}
			if strings.EqualFold(name, field) {
				// Reject aliases, but retain their presence to recognize an
				// ambiguous reply instead of dispatching it as a peer call.
				valid = false
				name = field
				break
			}
		}
		if fields[name] != nil {
			valid = false
		}
		fields[name] = value
	}
	token, err := d.Token()
	return fields, valid && err == nil && token == json.Delim('}') &&
		len(bytes.Trim(raw[d.InputOffset():], " \t\r\n")) == 0
}
