package main

import (
	"context"
	"net"
	"sync"
)

const maxLiveConnections = 8

// limitedListener closes each connection above maxLiveConnections at once.
type limitedListener struct {
	net.Listener
	slots chan struct{}
}

func listenLoopback(ctx context.Context) (*limitedListener, error) {
	var config net.ListenConfig
	listener, err := config.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	return &limitedListener{
		Listener: listener,
		slots:    make(chan struct{}, maxLiveConnections),
	}, nil
}

func (l *limitedListener) Accept() (net.Conn, error) {
	for {
		conn, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		select {
		case l.slots <- struct{}{}:
			return &limitedConnection{Conn: conn, release: func() { <-l.slots }}, nil
		default:
			// It took no slot, so there is none to give back.
			_ = conn.Close()
		}
	}
}

type limitedConnection struct {
	net.Conn
	once     sync.Once
	release  func()
	closeErr error
}

func (c *limitedConnection) Close() error {
	c.once.Do(func() {
		c.closeErr = c.Conn.Close()
		c.release()
	})
	return c.closeErr
}
