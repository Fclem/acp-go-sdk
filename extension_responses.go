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

func (c *Connection) handleBoundedResponse(method string, line []byte) bool {
	// Match any ID occurrence before the legacy decoder's last-wins value
	// can settle a different request. Aliases and duplicates fail validation.
	var r *BoundedExtensionRequest
	fields, valid := strictResponseFields(line, func(raw json.RawMessage) {
		if r != nil {
			return
		}
		id, err := canonicalJSONRPCIDKey(raw)
		if err == nil {
			c.mu.Lock()
			r = c.pendingBounded[id]
			c.mu.Unlock()
		}
	}, "id", "jsonrpc", "method", "params", "result", "error")
	if r == nil {
		return false
	}
	// Requests and responses have separate ID namespaces. An inbound call may
	// use the same ID; only an envelope carrying both shapes is ambiguous.
	if method != "" && fields["result"] == nil && fields["error"] == nil {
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
	errorFields, valid := strictResponseFields(failure, nil, "code", "message", "data")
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
func strictResponseFields(raw []byte, visitID func(json.RawMessage), reserved ...string) (map[string]json.RawMessage, bool) {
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
		if name == "id" && visitID != nil {
			visitID(value)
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
