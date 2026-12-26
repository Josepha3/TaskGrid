package storage

import (
	"errors"
	"io"
	"syscall"
)

// isBrokenConn recognises a connection that died mid-conversation.
func isBrokenConn(err error) bool {
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE)
}
