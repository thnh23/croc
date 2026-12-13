package message

// Live-stream control messages use the existing PAKE-encrypted channel. Payload
// bytes travel separately over one ordered data connection using src/stream.
const (
	TypeStreamOffer  Type = "stream-offer"
	TypeStreamReady  Type = "stream-ready"
	TypeStreamDone   Type = "stream-done"
	TypeStreamClosed Type = "stream-closed"
)
