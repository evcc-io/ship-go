package hub

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/evcc-io/ship-go/api"
	"github.com/evcc-io/ship-go/cert"
	"github.com/evcc-io/ship-go/logging"
	"github.com/evcc-io/ship-go/ship"
	"github.com/evcc-io/ship-go/util"
	"github.com/evcc-io/ship-go/ws"
	"github.com/gorilla/websocket"
)

// verifyPeerCertificate validates the peer certificate for WebSocket connections.
//
// This is the SHIP-TS-SEC-01/02 enforcement point for the server role (TC_SHIP_SEC_001 §4.4.1
// step 1, TC_SHIP_SEC_002 §4.4.2 step 2): cert.SkiFromCertificate recomputes SHA-1 over the
// public key and rejects the certificate if the SKI field does not match it, so a spoofed
// client certificate fails here - while the TLS handshake is still running - and crypto/tls
// answers with a bad_certificate alert instead of completing the WebSocket upgrade. There is
// no need to repeat that comparison in this function.
func (h *Hub) verifyPeerCertificate(rawCerts [][]byte, verifiedChains [][]*x509.Certificate) error {
	skiFound := false
	var validCert *x509.Certificate
	var certSKI string

	for _, v := range rawCerts {
		cerificate, err := x509.ParseCertificate(v)
		if err != nil {
			return err
		}

		if ski, err := cert.SkiFromCertificate(cerificate); err == nil {
			skiFound = true
			validCert = cerificate
			certSKI = ski
			break
		}
	}
	if !skiFound {
		return errors.New("no valid SKI provided in certificate")
	}

	// Log certificate expiration warnings (per SHIP spec 12.1.1)
	// This does not affect the connection - we log but still allow communication
	if validCert != nil {
		cert.LogCertificateExpiration(validCert, certSKI)
	}

	// SHIP 12.2.2: "The SHIP node with the greater SKI SHOULD check for double
	// connections directly during the TLS handshake." This is the earliest point at
	// which the peer is known, and it is early enough to retire an in-flight outgoing
	// connection attempt before this handshake completes.
	//
	// This hook never rejects the incoming connection - it only retires the older one.
	//
	// Note that "before the handshake completes" only holds under TLS 1.2, which SHIP 9
	// mandates: in TLS 1.3 the client is done as soon as it has sent its Finished, which
	// is before the server processes the client certificate and reaches this callback.
	// Against a peer that negotiates TLS 1.3 the older connection is still retired, just
	// not necessarily before the peer considers its handshake complete.
	remoteSKI := util.NormalizeSKI(certSKI)
	if resolveDoubleConnection(h.localService.SKI(), remoteSKI) == dcAdopt {
		h.supersedeForIncoming(remoteSKI)
	}

	return nil
}

// How long incoming connections from a SKI are rejected after its pairing was denied
// with CancelPairing. Limited in time so that two devices that denied each other can
// still be paired later.
const pairingDeniedBlockDuration = 5 * time.Minute

// requestSKI returns the normalized SKI of the client certificate, or "" if there is none.
func requestSKI(r *http.Request) string {
	if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
		return ""
	}

	ski, err := cert.SkiFromCertificate(r.TLS.PeerCertificates[0])
	if err != nil {
		return ""
	}

	return util.NormalizeSKI(ski)
}

// isPairingDenied reports whether incoming connections from the SKI are currently rejected.
// The fingerprint finds a trusted entry that has no SKI yet, as created by SHIP Pairing.
func (h *Hub) isPairingDenied(ski, fingerprint string) bool {
	// trust gained by other means than RegisterRemoteService, e.g. SHIP Pairing, wins
	if h.IsAutoAcceptEnabled() {
		return false
	}
	if service := h.ServiceForIdentifier(ski, fingerprint); service != nil && service.Trusted() {
		return false
	}

	h.muxCon.Lock()
	defer h.muxCon.Unlock()

	until, ok := h.deniedUntil[ski]
	if ok && !time.Now().Before(until) {
		delete(h.deniedUntil, ski)
		return false
	}
	return ok
}

// isDoubleConnectionRequest reports whether an incoming request comes from a SKI that
// already has a connection or is being dialled, i.e. whether it is a double connection in the sense of
// SHIP 12.2.2 rather than an additional peer.
func (h *Hub) isDoubleConnectionRequest(r *http.Request) bool {
	ski := requestSKI(r)
	if ski == "" {
		return false
	}

	// an outgoing dial to this SKI already holds a slot
	h.muxCon.RLock()
	_, initiating := h.connectionsInitiating[ski]
	h.muxCon.RUnlock()

	return initiating || h.isSkiConnected(ski)
}

// startWebsocketServer starts the SHIP websocket server
func (h *Hub) startWebsocketServer() error {
	addr := fmt.Sprintf(":%d", h.port)
	logging.Log().Debug("starting websocket server on", addr)

	h.httpServer = &http.Server{
		Addr:              addr,
		Handler:           h,
		ReadHeaderTimeout: time.Duration(time.Second * 10),
		ConnContext:       tlsConnContext,
		TLSConfig: &tls.Config{
			Certificates:           []tls.Certificate{h.certificate},
			ClientAuth:             tls.RequireAnyClientCert, // SHIP 9: Client authentication is required
			CipherSuites:           cert.CipherSuites,        // #nosec G402 // SHIP 9.1: the ciphers are reported insecure but are defined to be used by SHIP
			VerifyPeerCertificate:  h.verifyPeerCertificate,
			MinVersion:             tls.VersionTLS12, // SHIP 9: Mandatory TLS version
			SessionTicketsDisabled: true,             // SHIP 9.6: Disable session resumption to prevent bypassing VerifyPeerCertificate
		},
	}

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("websocket server failed to start: %w", err)
	}
	listener := recordLimitListener{tls.NewListener(ln, h.httpServer.TLSConfig)}

	serverStarted := h.serverStarted // capture for goroutine; prevents closing a replaced channel
	go func() {
		err := h.httpServer.Serve(listener)
		if err != nil && err != http.ErrServerClosed {
			logging.Log().Error("websocket server error:", err)
			h.serverStartErr = err
		}
		close(serverStarted)
	}()

	return nil
}

// ServeHTTP handles incoming HTTP connection requests
func (h *Hub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	r.TLS = requestTLS(r)

	// The user denied pairing with this SKI: reject it before the upgrade, so that its
	// retries neither run into a SHIP handshake nor are reported as pairing requests.
	if ski := requestSKI(r); ski != "" {
		fingerprint, _ := cert.FingerprintFromCertificate(r.TLS.PeerCertificates[0])
		if h.isPairingDenied(ski, fingerprint) {
			logging.Log().Debug("rejecting incoming connection, pairing was denied:", ski)
			http.Error(w, "Pairing denied", http.StatusForbidden)
			return
		}
	}

	// Check connection limit before accepting new connections.
	//
	// A second connection from a SKI we are already connected to is exempt: it replaces
	// the existing one rather than adding to the total, and SHIP 12.2.2 requires such a
	// double connection to be resolved by SKI comparison, not rejected on capacity.
	//
	// The slot is reserved until this connection is registered or has failed.
	doubleConnection := h.isDoubleConnectionRequest(r)
	h.muxCon.Lock()
	limitErr := h.validateConnectionLimit()
	if limitErr == nil || doubleConnection {
		h.connectionsIncoming++
	}
	h.muxCon.Unlock()

	if limitErr != nil && !doubleConnection {
		logging.Log().Debug("rejecting new incoming connection:", limitErr)
		http.Error(w, "Connection limit reached", http.StatusServiceUnavailable)
		return
	}
	defer func() {
		h.muxCon.Lock()
		h.connectionsIncoming--
		h.muxCon.Unlock()
	}()

	upgrader := websocket.Upgrader{
		CheckOrigin:  func(r *http.Request) bool { return true },
		Subprotocols: []string{api.ShipWebsocketSubProtocol}, // SHIP 10.2: Sub protocol "ship" is required
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		logConnectionError(err, "websocket upgrade failed:")
		return
	}

	// check if the client supports the ship sub protocol
	if conn.Subprotocol() != api.ShipWebsocketSubProtocol {
		logging.Log().Error("client does not support the ship sub protocol")
		h.safeClose(conn, "rejected connection")
		return
	}

	// check if the clients certificate provides a SKI
	if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
		logging.Log().Error("client certificate validation failed: no certificate provided")
		h.safeClose(conn, "rejected connection")
		return
	}

	ski, err := cert.SkiFromCertificate(r.TLS.PeerCertificates[0])
	if err != nil {
		logConnectionError(err, "client certificate SKI extraction failed:")
		h.safeClose(conn, "rejected connection")
		return
	}

	fingerprint, err := cert.FingerprintFromCertificate(r.TLS.PeerCertificates[0])
	if err != nil {
		logConnectionError(err, "client certificate fingerprint extraction failed:")
		h.safeClose(conn, "rejected connection")
		return
	}

	// Log certificate expiration warnings (per SHIP spec 12.1.1)
	// This does not affect the connection - we log but still allow communication
	cert.LogCertificateExpiration(r.TLS.PeerCertificates[0], ski)

	// Set read limit to prevent DoS attacks
	conn.SetReadLimit(ws.MaxMessageSize)

	// normalize the incoming SKI
	ski = util.NormalizeSKI(ski)
	logging.Log().Debug("incoming connection request from", ski)

	// Build a candidate from what the TLS handshake just gave us and merge
	// it into the registry. This single call handles all four cases:
	// new entry, SKI-on-existing-fingerprint-only entry, fingerprint-on-
	// existing-SKI-only entry, and exact match.
	candidate, candErr := api.NewServiceDetails(ski, fingerprint, "")
	if candErr != nil {
		logging.Log().Error("incoming connection: invalid identifiers", "ski", ski, "error", candErr)
		h.safeClose(conn, "rejected connection")
		return
	}
	service, mergeErr := h.mergeOrAddService(candidate)
	if mergeErr != nil {
		logging.Log().Error("incoming connection rejected: identifier conflict",
			"ski", ski, "fingerprint", fingerprint, "error", mergeErr)
		h.safeClose(conn, "identifier conflict")
		return
	}

	connectionStateDetail := service.ConnectionStateDetail()
	if connectionStateDetail.State() == api.ConnectionStateQueued {
		connectionStateDetail.SetState(api.ConnectionStateReceivedPairingRequest)
		// Convert SKI to ServiceIdentity for callback
		pairingIdentity := service.ToServiceIdentity()
		h.hubReader.ServicePairingDetailUpdate(pairingIdentity, connectionStateDetail)
	}

	// SHIP 12.2.2: if this is a second connection to the same SKI, the node with the
	// bigger SKI keeps the most recent one and closes the others - which is what
	// registerConnection does when it displaces the older connection. The smaller SKI
	// holds the new one back and lets the peer decide.
	if h.doubleConnectionAction(service.SKI()) == dcPark {
		h.parkConnection(conn, service, ship.ShipRoleServer)
		return
	}

	h.startShipConnection(conn, service, ship.ShipRoleServer)
}
