package mdns

import "github.com/evcc-io/ship-go/api"

// SimulatePairingDiscovery simulates the discovery of a pairing service for testing.
// Routes the TXT record through the same wire-encode and parseTxt pipeline as production providers.
func (m *MdnsManager) SimulatePairingDiscovery(txtRecord *api.ShipPairingTXT) {
	if txtRecord == nil {
		return
	}

	elements, ok := parseTxt(m.convertPairingTXTToArray(txtRecord))
	if !ok {
		return
	}

	// Process the simulated discovery
	m.processShipPairingMdnsEntry(elements, "servicename", false)
}
