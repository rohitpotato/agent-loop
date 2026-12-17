package main

import "sync"

// capWriter keeps the first max bytes of output and counts the rest.
// stdout and stderr write to it concurrently.
type capWriter struct {
	mu      sync.Mutex
	max     int
	buf     []byte
	dropped int
}

func newCapWriter(max int) *capWriter { return &capWriter{max: max} }

func (c *capWriter) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	keep := min(len(p), c.max-len(c.buf))
	c.buf = append(c.buf, p[:keep]...)
	c.dropped += len(p) - keep
	return len(p), nil
}

func (c *capWriter) truncated() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.dropped > 0
}

func (c *capWriter) String() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return string(c.buf)
}
