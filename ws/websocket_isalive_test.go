package ws

import (
	"net/http"
	"testing"
	"time"

	"github.com/evcc-io/ship-go/mocks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
)

// IsAlive is how the hub tells a dead registered connection from a live one when the
// peer leaves a double connection unresolved (SHIP 12.2.2).
func (s *WebsocketSuite) TestIsAlive() {
	assert.True(s.T(), s.sut.IsAlive(2*time.Second), "a peer that reads answers the ping")
}

func TestIsAliveWithoutPong(t *testing.T) {
	release := make(chan struct{})
	defer close(release)

	// the peer never reads, so it never answers a ping
	server, resp, clientConn := newWSServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		<-release
	}))
	defer server.Close()
	defer resp.Body.Close()

	reader := mocks.NewWebsocketDataReaderInterface(t)
	reader.EXPECT().HandleIncomingWebsocketMessage(mock.Anything).Maybe()
	reader.EXPECT().ReportConnectionError(mock.Anything).Maybe()

	sut := NewWebsocketConnection(clientConn, "test-ski")
	sut.InitDataProcessing(reader)
	defer sut.CloseDataConnection(0, "")

	assert.False(t, sut.IsAlive(100*time.Millisecond), "no pong within the timeout")

	sut.close()
	assert.False(t, sut.IsAlive(time.Second), "a closed connection is not alive")
}
