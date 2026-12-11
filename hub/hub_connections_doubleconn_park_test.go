package hub

import (
	"crypto/tls"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/evcc-io/ship-go/api"
	"github.com/evcc-io/ship-go/mocks"
	"github.com/evcc-io/ship-go/model"
	"github.com/evcc-io/ship-go/ship"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// SHIP 12.2.2 on the smaller-SKI side: a new connection to a SKI that already has one is
// parked before its SHIP handshake until the peer resolves the duplicate, or until
// doubleConnectionResolveTimeout and a ping of the registered connection decide.

const (
	parkLocalSKI  = "0000000000000000000000000000000000000001"
	parkRemoteSKI = "ffffffffffffffffffffffffffffffffffffffff"
)

// pingableConn is a registered connection whose liveness check the test controls.
type pingableConn struct {
	*mocks.ShipConnectionInterface
	alive atomic.Bool
}

func (c *pingableConn) IsAlive(time.Duration) bool { return c.alive.Load() }

// peerEnd is the remote end of a parked websocket.
type peerEnd struct {
	conn     *websocket.Conn
	messages chan []byte
	closed   chan error
}

// parkFixture is a hub on the smaller-SKI side with a registered connection to the peer.
type parkFixture struct {
	hub        *Hub
	reader     *stubHubReader
	service    *api.ServiceDetails
	registered *pingableConn
}

// setParkTimeouts shortens the resolve timer and the ping timeout for one test.
func setParkTimeouts(t *testing.T, resolve, ping time.Duration) {
	t.Helper()
	oldResolve, oldPing := doubleConnectionResolveTimeout, parkedPingTimeout
	doubleConnectionResolveTimeout, parkedPingTimeout = resolve, ping
	t.Cleanup(func() { doubleConnectionResolveTimeout, parkedPingTimeout = oldResolve, oldPing })
}

func newParkFixture(t *testing.T) *parkFixture {
	t.Helper()

	mdnsService := mocks.NewMdnsInterface(t)
	mdnsService.EXPECT().AnnounceMdnsEntry().Return(nil).Maybe()
	mdnsService.EXPECT().RequestMdnsEntries().Maybe()
	mdnsService.EXPECT().Shutdown().Maybe()

	localService, err := api.NewServiceDetails(parkLocalSKI, "", "")
	require.NoError(t, err)
	localService.SetShipID("local-ship-id")

	reader := newStubHubReader()
	hub, err := newTestHub(reader, mdnsService, 0, tls.Certificate{}, localService, nil)
	require.NoError(t, err)
	t.Cleanup(hub.Shutdown)

	service, err := api.NewServiceDetails(parkRemoteSKI, "", "")
	require.NoError(t, err)

	registered := &pingableConn{ShipConnectionInterface: mocks.NewShipConnectionInterface(t)}
	registered.alive.Store(true)
	registered.EXPECT().RemoteSKI().Return(parkRemoteSKI).Maybe()
	// test cleanup; any other close of the registered connection fails the test
	registered.EXPECT().CloseConnection(false, 0, "hub shutdown").Maybe()

	hub.muxCon.Lock()
	hub.connections[parkRemoteSKI] = registered
	hub.muxCon.Unlock()

	require.Equal(t, dcPark, hub.doubleConnectionAction(parkRemoteSKI), "the fixture must be the smaller-SKI side")

	return &parkFixture{hub: hub, reader: reader, service: service, registered: registered}
}

// newParkedSocket returns the local end of a fresh websocket, to be parked, and the
// peer's end, which records what it receives.
func newParkedSocket(t *testing.T) (*websocket.Conn, *peerEnd) {
	t.Helper()

	local := make(chan *websocket.Conn, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		local <- conn
	}))
	t.Cleanup(server.Close)

	conn, resp, err := websocket.DefaultDialer.Dial(strings.Replace(server.URL, "http://", "ws://", 1), nil)
	require.NoError(t, err)
	_ = resp.Body.Close()
	t.Cleanup(func() { _ = conn.Close() })

	peer := &peerEnd{conn: conn, messages: make(chan []byte, 16), closed: make(chan error, 1)}
	go func() {
		for {
			_, msg, err := conn.ReadMessage()
			if err != nil {
				peer.closed <- err
				return
			}
			peer.messages <- msg
		}
	}()

	return <-local, peer
}

func (p *peerEnd) expectCMI(t *testing.T) {
	t.Helper()
	select {
	case msg := <-p.messages:
		require.NotEmpty(t, msg)
		assert.Equal(t, model.MsgTypeInit, msg[0], "the first message must be the CMI init")
	case err := <-p.closed:
		t.Fatalf("connection closed instead of a CMI message: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("no CMI message: the SHIP handshake was not started")
	}
}

func (p *peerEnd) expectClose(t *testing.T, code int, text string) {
	t.Helper()
	select {
	case msg := <-p.messages:
		t.Fatalf("unexpected message on a parked connection: % x", msg)
	case err := <-p.closed:
		var closeErr *websocket.CloseError
		require.True(t, errors.As(err, &closeErr), "expected a close frame, got %v", err)
		assert.Equal(t, code, closeErr.Code)
		assert.Equal(t, text, closeErr.Text)
	case <-time.After(2 * time.Second):
		t.Fatal("the parked connection was not closed")
	}
}

func (f *parkFixture) parked() *parkedConnection {
	f.hub.muxCon.RLock()
	defer f.hub.muxCon.RUnlock()
	return f.hub.parked[parkRemoteSKI]
}

func (f *parkFixture) registeredConnection() api.ShipConnectionInterface {
	f.hub.muxCon.RLock()
	defer f.hub.muxCon.RUnlock()
	return f.hub.connections[parkRemoteSKI]
}

// Parking leaves the registered connection alone and does not start a handshake.
func TestDoubleConnPark_HoldsTheNewConnectionBack(t *testing.T) {
	setParkTimeouts(t, time.Hour, time.Hour)
	f := newParkFixture(t)

	conn, peer := newParkedSocket(t)
	f.hub.parkConnection(conn, f.service, ship.ShipRoleClient)

	require.NotNil(t, f.parked())
	assert.Same(t, f.registered, f.registeredConnection(), "the registered connection must stay")

	select {
	case msg := <-peer.messages:
		t.Fatalf("a parked connection must not start the SHIP handshake, got % x", msg)
	case <-time.After(100 * time.Millisecond):
	}
}

// a) The peer closes the registered connection: the parked one is adopted, with the role
// it was parked with.
func TestDoubleConnPark_AdoptedWhenPeerClosesRegistered(t *testing.T) {
	setParkTimeouts(t, time.Hour, time.Hour)

	t.Run("client", func(t *testing.T) {
		f := newParkFixture(t)
		conn, peer := newParkedSocket(t)
		f.hub.parkConnection(conn, f.service, ship.ShipRoleClient)

		f.hub.HandleConnectionClosed(f.registered, true)

		// SHIP client sends CMI first
		peer.expectCMI(t)
		assert.Nil(t, f.parked())
		assert.Eventually(t, func() bool {
			_, ok := f.registeredConnection().(*ship.ShipConnection)
			return ok
		}, 2*time.Second, 10*time.Millisecond, "the adopted connection must be registered")
		assert.Equal(t, 1, f.reader.count(parkRemoteSKI), "the closed connection is reported once")
	})

	t.Run("server", func(t *testing.T) {
		f := newParkFixture(t)
		conn, peer := newParkedSocket(t)
		f.hub.parkConnection(conn, f.service, ship.ShipRoleServer)

		// the peer's CMI arrives while parked and has to survive until adoption
		require.NoError(t, peer.conn.WriteMessage(websocket.BinaryMessage, model.ShipInit))
		select {
		case msg := <-peer.messages:
			t.Fatalf("a parked server must not answer CMI yet, got % x", msg)
		case <-time.After(100 * time.Millisecond):
		}

		f.hub.HandleConnectionClosed(f.registered, true)

		// SHIP server answers the CMI it was sent
		peer.expectCMI(t)
		assert.Nil(t, f.parked())
	})
}

// A connection that was displaced rather than registered does not trigger adoption.
func TestDoubleConnPark_UnregisteredCloseKeepsParked(t *testing.T) {
	setParkTimeouts(t, time.Hour, time.Hour)
	f := newParkFixture(t)
	conn, _ := newParkedSocket(t)
	f.hub.parkConnection(conn, f.service, ship.ShipRoleClient)

	other := mocks.NewShipConnectionInterface(t)
	other.EXPECT().RemoteSKI().Return(parkRemoteSKI).Maybe()
	f.hub.HandleConnectionClosed(other, true)

	assert.NotNil(t, f.parked())
	assert.Same(t, f.registered, f.registeredConnection())
}

// b) The peer closes the parked connection: it is dropped quietly when the park is
// resolved, the registered connection is untouched and nothing is reported.
func TestDoubleConnPark_PeerClosesParked(t *testing.T) {
	setParkTimeouts(t, 20*time.Millisecond, 50*time.Millisecond)
	f := newParkFixture(t)
	conn, peer := newParkedSocket(t)
	f.hub.parkConnection(conn, f.service, ship.ShipRoleServer)

	require.NoError(t, peer.conn.Close())

	assert.Eventually(t, func() bool { return f.parked() == nil }, 2*time.Second, 5*time.Millisecond)
	assert.Same(t, f.registered, f.registeredConnection())
	assert.Zero(t, f.reader.count(parkRemoteSKI))
}

// c) The peer does not resolve within the timeout and the registered connection answers
// the ping: the parked connection is closed.
func TestDoubleConnPark_TimeoutRegisteredAlive(t *testing.T) {
	setParkTimeouts(t, 20*time.Millisecond, 50*time.Millisecond)
	f := newParkFixture(t)
	conn, peer := newParkedSocket(t)
	f.hub.parkConnection(conn, f.service, ship.ShipRoleClient)

	peer.expectClose(t, 4001, "double connection")
	assert.Nil(t, f.parked())
	assert.Same(t, f.registered, f.registeredConnection())
	assert.Zero(t, f.reader.count(parkRemoteSKI))
}

// c) The peer does not resolve within the timeout and the registered connection does not
// answer: it is closed and the parked connection adopted.
func TestDoubleConnPark_TimeoutRegisteredDead(t *testing.T) {
	setParkTimeouts(t, 20*time.Millisecond, 50*time.Millisecond)
	f := newParkFixture(t)
	f.registered.alive.Store(false)

	closed := make(chan struct{})
	f.registered.EXPECT().CloseConnection(false, 4001, "double connection").
		Run(func(bool, int, string) {
			// what ShipConnection.CloseConnection does
			f.hub.HandleConnectionClosed(f.registered, false)
			close(closed)
		}).Once()

	conn, peer := newParkedSocket(t)
	f.hub.parkConnection(conn, f.service, ship.ShipRoleClient)

	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("the dead registered connection was not closed")
	}
	peer.expectCMI(t)
	assert.Nil(t, f.parked())
}

// d) A more recent connection replaces the parked one, which is closed.
func TestDoubleConnPark_NewerParkReplacesOlder(t *testing.T) {
	setParkTimeouts(t, time.Hour, time.Hour)
	f := newParkFixture(t)

	connA, peerA := newParkedSocket(t)
	f.hub.parkConnection(connA, f.service, ship.ShipRoleClient)
	connB, _ := newParkedSocket(t)
	f.hub.parkConnection(connB, f.service, ship.ShipRoleServer)

	peerA.expectClose(t, 4001, "double connection")
	require.NotNil(t, f.parked())
	assert.Same(t, connB, f.parked().conn)
	assert.Same(t, f.registered, f.registeredConnection())
}

// If the registered connection went away before the park, the new one is adopted at once.
func TestDoubleConnPark_NoRegisteredConnectionAdoptsAtOnce(t *testing.T) {
	setParkTimeouts(t, time.Hour, time.Hour)
	f := newParkFixture(t)
	f.hub.UnregisterConnectionIfMatch(parkRemoteSKI, f.registered)

	conn, peer := newParkedSocket(t)
	f.hub.parkConnection(conn, f.service, ship.ShipRoleClient)

	peer.expectCMI(t)
	assert.Nil(t, f.parked())
}

// Hub shutdown closes a parked connection, and one parked afterwards is closed at once.
func TestDoubleConnPark_Shutdown(t *testing.T) {
	setParkTimeouts(t, time.Hour, time.Hour)
	f := newParkFixture(t)

	conn, peer := newParkedSocket(t)
	f.hub.parkConnection(conn, f.service, ship.ShipRoleClient)

	f.hub.Shutdown()
	peer.expectClose(t, 4001, "hub shutdown")
	assert.Nil(t, f.parked())

	late, latePeer := newParkedSocket(t)
	f.hub.parkConnection(late, f.service, ship.ShipRoleClient)
	select {
	case <-latePeer.closed:
	case <-time.After(2 * time.Second):
		t.Fatal("a connection parked after shutdown must be closed")
	}
	assert.Nil(t, f.parked())
}

// Removing the service drops the parked connection, so closing the registered one does
// not adopt it.
func TestDoubleConnPark_UnregisterServiceDropsParked(t *testing.T) {
	setParkTimeouts(t, time.Hour, time.Hour)
	f := newParkFixture(t)
	f.registered.EXPECT().CloseConnection(true, 4500, mock.Anything).Maybe()

	conn, peer := newParkedSocket(t)
	f.hub.parkConnection(conn, f.service, ship.ShipRoleClient)

	f.hub.UnregisterRemoteService(api.SKIToServiceIdentity(parkRemoteSKI))
	peer.expectClose(t, 4001, "double connection")
	assert.Nil(t, f.parked())
}

// End to end against a compliant bigger-SKI peer: it keeps the most recent connection B
// and closes A. The DUT parks B and adopts it once A is gone, well before the timeout.
func TestDoubleConn_SmallerSkiAdoptsWhatPeerKeeps(t *testing.T) {
	setParkTimeouts(t, time.Hour, time.Hour)
	log := newDcEventLog()
	toolCert, dutCert := certsBySkiOrder(t) // DUT = smaller SKI

	tool := newTestTool(t, log, toolCert, policyKeepMostRecent)
	dut := newDUT(t, dutCert)
	peer := dut.trust(t, tool.ski)

	host, port := tool.address()
	require.NoError(t, <-dut.dial(peer, host, port), "connection A must be established\n%s", log.dump())
	log.waitFor(t, evACmiRx, 5*time.Second)

	connB, err := tool.dialDUT(dut.port, 0)
	require.NoError(t, err, "connection B must be accepted\n%s", log.dump())
	require.NoError(t, tool.sendCMI(connB))

	log.waitFor(t, evAClosed, 5*time.Second)
	log.waitFor(t, evBHelloRx, 5*time.Second)
	assert.False(t, log.has(evBClosed), "the connection the peer kept must stay open\n%s", log.dump())
	assert.Equal(t, 1, dut.connectionCount(), "exactly one connection must remain registered\n%s", log.dump())
}
