package hub

import (
	"maps"
	"net"
	"slices"
	"sort"
	"strings"

	"github.com/evcc-io/ship-go/api"
	"github.com/evcc-io/ship-go/cert"
)

var _ api.MdnsReportInterface = (*Hub)(nil)

// Process reported mDNS services
func (h *Hub) ReportMdnsEntries(entries map[string]*api.MdnsEntry, newEntries bool) {
	// before any dial is scheduled, so a record that is back is online again
	h.updateMdnsOffline(entries)

	var mdnsEntries []*api.MdnsEntry

	for _, entry := range entries {
		mdnsEntries = append(mdnsEntries, entry)

		if !cert.IsSkiFormatValid(entry.Ski) {
			continue
		}

		// check if this ski is already connected
		if h.isSkiConnected(entry.Ski) {
			continue
		}

		// Check if the remote service is paired or queued for connection
		service := h.ServiceForIdentifier(entry.Ski, "")
		if service != nil {
			if !service.Trusted() {
				continue
			}
		} else {
			// devA via SHIP Pairing does not know the SKI at this point,
			// but has the fingerprint and SHIP ID. The fingerprint is not announced via mDNS!

			// Make sure SHIP ID is not empty
			if len(entry.Identifier) == 0 {
				continue
			}

			service = h.serviceForTrustedShipID(entry.Identifier)
			if service == nil {
				continue
			}
			// Make sure SKI is not present, to match our criteiron
			if len(service.SKI()) != 0 {
				continue
			}
			// Fingerprint format validation; a stored fingerprint may be lowercase
			if !cert.IsFingerprintFormatValid(strings.ToUpper(service.Fingerprint())) {
				continue
			}
			// Do not store the announced SKI: anyone can announce this SHIP ID. The dial
			// stores it once the certificate matched the fingerprint (Pairing Service 10.2).
		}

		service.SetAutoAccept(entry.Register)

		// patch the addresses list if an IPv4 address was provided
		if service.IPv4() != "" {
			if ip := net.ParseIP(service.IPv4()); ip != nil {
				entry.Addresses = []net.IP{ip}
			}
		}

		copyEntry := *entry
		h.coordinateConnectionInitations(copyEntry.Ski, &copyEntry)
	}

	sort.Slice(mdnsEntries, func(i, j int) bool {
		item1 := mdnsEntries[i]
		item2 := mdnsEntries[j]
		a := strings.ToLower(item1.Brand + item1.Model + item1.Ski)
		b := strings.ToLower(item2.Brand + item2.Model + item2.Ski)
		return a < b
	})

	if newEntries {
		h.muxMdns.Lock()
		h.knownMdnsEntries = mdnsEntries
		h.muxMdns.Unlock()
	}

	var remoteServices []api.RemoteMdnsService

	for _, entry := range entries {
		remoteService := api.RemoteMdnsService{
			Name:       entry.Name,
			Ski:        entry.Ski,
			ShipID:     entry.Identifier,
			Brand:      entry.Brand,
			Type:       entry.Type,
			Model:      entry.Model,
			Serial:     entry.Serial,
			Categories: entry.Categories,
			Addresses:  entry.Addresses,
		}

		remoteServices = append(remoteServices, remoteService)
	}

	h.hubReader.VisibleRemoteMdnsServicesUpdated(remoteServices)
}

// updateMdnsOffline marks SKIs with a scheduled dial that the report lacks as offline (SHIP 8.2).
// The dial is kept, so a node that is back before it fires is still dialled (enbility/ship-go#88).
func (h *Hub) updateMdnsOffline(entries map[string]*api.MdnsEntry) {
	online := make(map[string]bool, len(entries))
	for _, entry := range entries {
		online[entry.Ski] = true
	}

	h.muxTimers.RLock()
	scheduled := slices.Collect(maps.Keys(h.connectionDelayTimers))
	h.muxTimers.RUnlock()

	h.muxMdns.Lock()
	defer h.muxMdns.Unlock()

	maps.DeleteFunc(h.mdnsOffline, func(ski string, _ struct{}) bool { return online[ski] })

	for _, ski := range scheduled {
		if !online[ski] {
			if h.mdnsOffline == nil {
				h.mdnsOffline = make(map[string]struct{})
			}
			h.mdnsOffline[ski] = struct{}{}
		}
	}
}

// takeMdnsOffline reports whether the SKI dropped out of mDNS, and clears the mark:
// only a later report can schedule the next dial, and that report sets the state again.
func (h *Hub) takeMdnsOffline(ski string) bool {
	h.muxMdns.Lock()
	defer h.muxMdns.Unlock()

	_, offline := h.mdnsOffline[ski]
	delete(h.mdnsOffline, ski)

	return offline
}

// serviceForMdnsEntry returns the service to dial for a discovered SKI: the entry with that SKI,
// or else the trusted entry without SKI whose SHIP ID the record announces.
func (h *Hub) serviceForMdnsEntry(ski string, entry *api.MdnsEntry) *api.ServiceDetails {
	if service := h.ServiceForIdentifier(ski, ""); service != nil {
		return service
	}
	if entry == nil || entry.Identifier == "" {
		return nil
	}
	service := h.serviceForTrustedShipID(entry.Identifier)
	if service == nil || service.SKI() != "" {
		return nil
	}
	return service
}
