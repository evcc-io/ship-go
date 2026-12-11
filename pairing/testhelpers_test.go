package pairing

import (
	"crypto/x509"

	"github.com/evcc-io/ship-go/api"
	"github.com/evcc-io/ship-go/cert"
)

// Test-only helpers, moved out of production code.

// NewRingBufferHistoryProviderLegacy creates a bounded ring buffer with SHIP spec defaults
// without persistence
func NewRingBufferHistoryProviderLegacy(maxSize int) *RingBufferHistoryProvider {
	if maxSize < 10 {
		maxSize = 10 // SHIP spec minimum
	}

	return &RingBufferHistoryProvider{
		persistence: nil, // No persistence
		entries:     make([]api.DigestEntry, maxSize),
		maxSize:     maxSize,
		next:        0,
	}
}

// GetCurrentEntry returns the most recently trusted device per SHIP spec section 11.4
func (r *RingBufferHistoryProvider) GetCurrentEntry() (*api.DigestEntry, error) {
	r.mux.RLock()
	defer r.mux.RUnlock()

	if r.next == 0 && r.entries[0].Algorithm == "" {
		return nil, api.ErrHistoryProviderNotSet // No entries yet
	}

	// Calculate current index per SHIP spec: current = next - 1
	current := r.next - 1
	if current < 0 {
		current = r.maxSize - 1
	}

	entry := r.entries[current]
	if entry.Algorithm == "" {
		return nil, api.ErrHistoryProviderNotSet // Entry not set
	}

	return &entry, nil
}

// GetLocalFingerprint returns the SHA-256 fingerprint of the local certificate
func (s *Service) GetLocalFingerprint() (string, error) {
	if s.localCert == nil {
		return "", api.ErrInvalidCertificate
	}
	return cert.FingerprintFromCertificate(s.localCert)
}

// ValidateRemoteFingerprint validates a remote certificate against expected fingerprint
func (s *Service) ValidateRemoteFingerprint(remoteCert *x509.Certificate, expectedFingerprint string) error {
	return cert.ValidateFingerprint(remoteCert, expectedFingerprint)
}

// OnConnectionEstablished handles SHIP connection establishment
func (p *PairingAnnouncer) OnConnectionEstablished(ski string) {
	// Cleanup pairing announcement per SHIP spec section 4.2
	p.mux.Lock()
	defer p.mux.Unlock()

	if p.announcing && p.mdns != nil && p.currentInstanceID != "" {
		_ = p.mdns.UnannouncePairingService(p.currentInstanceID)
		p.announcing = false
		p.currentTarget.Clear()
		p.currentInstanceID = ""
	}
}
