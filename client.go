package sse

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
)

type Client struct {
	Channels          []string
	Connection        *http.Client
	MaxBufferSize     int
}

func (c *Client) Subscribe(channel ...string) {
	c.Channels = append(c.Channels, channel...)
}

func (c *Client) Do(request *http.Request, handler func(*Event) error) error {
	request.Header.Set("Cache-Control", "no-cache")
	request.Header.Set("Accept", "text/event-stream")
	request.Header.Set("Connection", "keep-alive")

	resp, err := c.Connection.Do(request)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("could not connect to stream: %s", http.StatusText(resp.StatusCode))
	}
	reader := NewEventStreamReader(resp.Body, c.MaxBufferSize)

	return c.readLoop(reader, handler)
}

func (c *Client) readLoop(reader *EventStreamReader, handler func(*Event) error) error {
	for {
		// Read each new line and process the type of event
		eventData, err := reader.ReadEvent()
		if err != nil {
			if err == io.EOF {
				return nil
			}
			// run user specified disconnect function
			return err
		}

		// If we get an error, ignore it.
		event, err := c.processEvent(eventData)
		if err != nil {
			return err
		}
		if !event.hasContent() {
			continue
		}
		if err := handler(event); err != nil {
			return err
		}
	}
}

func (c *Client) processEvent(msg []byte) (event *Event, err error) {
	var e Event

	if len(msg) < 1 {
		return nil, errors.New("event message was empty")
	}

	// Normalize the crlf to lf to make it easier to split the lines.
	// Split the line by "\n" or "\r", per the spec.
	for _, line := range bytes.FieldsFunc(msg, func(r rune) bool { return r == '\n' || r == '\r' }) {
		for _, channel := range c.Channels {
			if bytes.HasPrefix(line, StringToBytes(channel)) {
				e.Raw[string(channel)] = trimHeader(len(channel), line)
			}
		}
	}

	return &e, err
}

func trimHeader(size int, data []byte) []byte {
	if data == nil || len(data) < size {
		return data
	}

	data = data[size:]
	// Remove optional leading whitespace
	if len(data) > 0 && data[0] == 32 {
		data = data[1:]
	}
	// Remove trailing new line
	if len(data) > 0 && data[len(data)-1] == 10 {
		data = data[:len(data)-1]
	}
	return data
}
