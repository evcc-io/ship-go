package hub

import (
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/evcc-io/ship-go/api"
	"github.com/evcc-io/ship-go/cert"
	"github.com/evcc-io/ship-go/util"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// An incoming connection from a SKI whose pairing was denied with CancelPairing is
// rejected before the websocket upgrade, until the block expires, the SKI is registered
// or auto accept is enabled.
func TestServeHTTP_RejectsDeniedSKI(t *testing.T) {
	hub := setupTestHubForTimer(t)

	certificate, err := cert.CreateCertificate("unit", "org", "DE", "denied")
	require.NoError(t, err)
	leaf, err := x509.ParseCertificate(certificate.Certificate[0])
	require.NoError(t, err)
	ski, err := cert.SkiFromCertificate(leaf)
	require.NoError(t, err)
	ski = util.NormalizeSKI(ski)
	identity := api.NewServiceIdentity(ski, "", "")

	serve := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest("GET", "/ship", nil)
		req.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{leaf}}
		w := httptest.NewRecorder()
		hub.ServeHTTP(w, req)
		return w
	}

	// not denied: the request gets as far as the websocket upgrade, which fails on the plain request
	assert.Equal(t, http.StatusBadRequest, serve().Code)

	hub.CancelPairing(identity)
	assert.Equal(t, http.StatusForbidden, serve().Code)
	assert.Nil(t, hub.ServiceForIdentifier(ski, ""), "a rejected request must not create a registry entry")

	// auto accept overrides the block
	hub.muxReg.Lock()
	hub.autoaccept = true
	hub.muxReg.Unlock()
	assert.Equal(t, http.StatusBadRequest, serve().Code)
	hub.muxReg.Lock()
	hub.autoaccept = false
	hub.muxReg.Unlock()
	assert.Equal(t, http.StatusForbidden, serve().Code)

	// the block is limited in time
	hub.muxCon.Lock()
	hub.deniedUntil[ski] = time.Now().Add(-time.Second)
	hub.muxCon.Unlock()
	assert.Equal(t, http.StatusBadRequest, serve().Code)

	// registering the service lifts the block
	hub.CancelPairing(identity)
	assert.Equal(t, http.StatusForbidden, serve().Code)
	hub.RegisterRemoteService(identity)
	assert.Equal(t, http.StatusBadRequest, serve().Code)
	hub.muxCon.Lock()
	assert.NotContains(t, hub.deniedUntil, ski)
	hub.muxCon.Unlock()
}
