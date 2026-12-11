package hub

import (
	"strings"
	"sync"
	"time"

	"github.com/evcc-io/ship-go/api"
	"github.com/evcc-io/ship-go/util"
)

// Test-only helpers, moved out of production code.

// addService delegates to mergeOrAddService. Returns false only when the
// candidate is nil or its identifiers conflict with an existing entry.
func (h *Hub) addService(service *api.ServiceDetails) bool {
	if service == nil {
		return false
	}
	_, err := h.mergeOrAddService(service)
	return err == nil
}

// removeService removes a service by SKI and/or fingerprint, matching like
// ServiceForIdentifierFull (normalized SKI, case-insensitive fingerprint).
func (h *Hub) removeService(ski, fingerprint string) {
	ski = util.NormalizeSKI(ski)
	if ski == "" && fingerprint == "" {
		return
	}

	h.muxReg.Lock()
	defer h.muxReg.Unlock()

	for i, service := range h.remoteServices {
		if ski != "" && service.SKI() != ski {
			continue
		}
		if fingerprint != "" && !strings.EqualFold(service.Fingerprint(), fingerprint) {
			continue
		}

		h.remoteServices = append(h.remoteServices[:i], h.remoteServices[i+1:]...)
		return
	}
}

// IsTracking returns true if the tracker is currently tracking the specified device.
func (t *AddCuReplacementTracker) IsTracking(shipID string) bool {
	t.mutex.RLock()
	defer t.mutex.RUnlock()

	// Empty ShipID is never considered as "being tracked"
	// Even if tracker's pairedDeviceShipID is also empty (initial state)
	if shipID == "" {
		return false
	}

	return t.pairedDeviceShipID == shipID
}

// NewAddCuReplacementTrackerWithTimeout creates a tracker with custom timeout.
func NewAddCuReplacementTrackerWithTimeout(timeout time.Duration) *AddCuReplacementTracker {
	return &AddCuReplacementTracker{
		timeout: timeout,
		mutex:   sync.RWMutex{},
	}
}

// IsTimerActive returns true if a lifetime timer is running for the device.
func (t *AnnouncementLifetimeTracker) IsTimerActive(shipID string) bool {
	t.mutex.RLock()
	defer t.mutex.RUnlock()

	if shipID == "" {
		return false
	}

	_, exists := t.timers[shipID]
	return exists
}
