package hub

import (
	"crypto/x509"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/evcc-io/ship-go/api"
	"github.com/evcc-io/ship-go/cert"
	"github.com/evcc-io/ship-go/mocks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// newMdnsTestHub builds a Hub with the state ReportMdnsEntries touches.
func newMdnsTestHub(mockMdns api.MdnsInterface) *Hub {
	return &Hub{
		connections:              make(map[string]api.ShipConnectionInterface),
		remoteServices:           make([]*api.ServiceDetails, 0),
		connectionAttemptCounter: make(map[string]int),
		connectionsInitiating:    make(map[string]*dialState),
		connectionAttemptRunning: make(map[string]bool),
		connectionDelayTimers:    make(map[string]*connectionDelayTimer),
		knownMdnsEntries:         make([]*api.MdnsEntry, 0),
		mdns:                     mockMdns,
	}
}

func TestReportMdnsEntries(t *testing.T) {
	mockMdns := mocks.NewMdnsInterface(t)
	hub := newMdnsTestHub(mockMdns)

	entries := map[string]*api.MdnsEntry{
		"service1": {
			Name:       "Service 1",
			Ski:        "SKI1",
			Identifier: "ID1",
			Path:       "/ws",
			Register:   true,
			Brand:      "BrandA",
			Type:       "TypeA",
			Model:      "ModelA",
			Serial:     "SerialA",
			Categories: []api.DeviceCategoryType{api.DeviceCategoryTypeEMobility},
			Host:       "host1.local",
			Port:       1234,
			Addresses:  []net.IP{net.ParseIP("192.168.1.2")},
		},
		"service2": {
			Name:       "Service 2",
			Ski:        "SKI2",
			Identifier: "ID2",
			Path:       "/ws",
			Register:   false,
			Brand:      "BrandB",
			Type:       "TypeB",
			Model:      "ModelB",
			Serial:     "SerialB",
			Categories: []api.DeviceCategoryType{api.DeviceCategoryTypeHVAC},
			Host:       "host2.local",
			Port:       5678,
			Addresses:  []net.IP{net.ParseIP("192.168.1.3")},
		},
	}

	// Create mock HubReader using the official mock
	mockHubReader := mocks.NewHubReaderInterface(t)

	// Set up expectation for VisibleRemoteMdnsServicesUpdated call
	var receivedEntries []api.RemoteMdnsService
	mockHubReader.EXPECT().VisibleRemoteMdnsServicesUpdated(mock.AnythingOfType("[]api.RemoteMdnsService")).
		RunAndReturn(func(entries []api.RemoteMdnsService) {
			receivedEntries = entries
		}).
		Once()

	hub.hubReader = mockHubReader

	hub.ReportMdnsEntries(entries, true)

	// Verify the mock expectations
	mockHubReader.AssertExpectations(t)

	if len(receivedEntries) != 2 {
		t.Errorf("Expected 2 remote services, got %d", len(receivedEntries))
	}

	for _, entry := range receivedEntries {
		if entry.Name == "Service 1" {
			if entry.Ski != "SKI1" || entry.Brand != "BrandA" {
				t.Errorf("Service 1 fields do not match")
			}
			assert.Equal(t, []net.IP{net.ParseIP("192.168.1.2")}, entry.Addresses)
		}
		if entry.Name == "Service 2" {
			if entry.Ski != "SKI2" || entry.Brand != "BrandB" {
				t.Errorf("Service 2 fields do not match")
			}
		}
	}
}

func TestReportMdnsEntries_WithConnectedService(t *testing.T) {
	mockMdns := mocks.NewMdnsInterface(t)
	hub := newMdnsTestHub(mockMdns)

	// Add a connected service
	ski := "SKI1"
	mockConnection := mocks.NewShipConnectionInterface(t)
	hub.connections[ski] = mockConnection

	entries := map[string]*api.MdnsEntry{
		"service1": {
			Name:       "Service 1",
			Ski:        ski,
			Identifier: "ID1",
			Register:   true,
		},
	}

	mockHubReader := mocks.NewHubReaderInterface(t)
	mockHubReader.EXPECT().VisibleRemoteMdnsServicesUpdated(mock.AnythingOfType("[]api.RemoteMdnsService")).Once()
	hub.hubReader = mockHubReader

	hub.ReportMdnsEntries(entries, true)

	// Since the service is already connected, coordinateConnectionInitations should not be called
	mockHubReader.AssertExpectations(t)
}

func TestReportMdnsEntries_WithUnpairedService(t *testing.T) {
	mockMdns := mocks.NewMdnsInterface(t)
	hub := newMdnsTestHub(mockMdns)

	ski := "SKI1"
	service, err := api.NewServiceDetails(ski, "", "")
	assert.NoError(t, err)
	service.SetTrusted(false) // Not paired
	hub.remoteServices = append(hub.remoteServices, service)

	entries := map[string]*api.MdnsEntry{
		"service1": {
			Name:       "Service 1",
			Ski:        ski,
			Identifier: "ID1",
			Register:   true,
		},
	}

	mockHubReader := mocks.NewHubReaderInterface(t)
	mockHubReader.EXPECT().VisibleRemoteMdnsServicesUpdated(mock.AnythingOfType("[]api.RemoteMdnsService")).Once()
	hub.hubReader = mockHubReader

	hub.ReportMdnsEntries(entries, true)

	// Since the service is not paired, coordinateConnectionInitations should not be called
	mockHubReader.AssertExpectations(t)
}

func TestReportMdnsEntries_WithTrustedServiceAndIPv4(t *testing.T) {
	mockMdns := mocks.NewMdnsInterface(t)
	// Set up mock to expect AnnounceMdnsEntry call when checkAutoReannounce is triggered
	mockMdns.EXPECT().AnnounceMdnsEntry().Return(nil).Maybe()
	mockMdns.EXPECT().RequestMdnsEntries().Maybe()

	hub := newMdnsTestHub(mockMdns)

	ski := "0123456789abcdef0123456789abcdefffffffff"
	service, err := api.NewServiceDetails(ski, "", "")
	assert.NoError(t, err)
	service.SetTrusted(true)                                            // Paired
	service.SetIPv4("192.168.1.100")                                    // Set IPv4 address
	service.ConnectionStateDetail().SetState(api.ConnectionStateQueued) // Queued for connection
	hub.remoteServices = append(hub.remoteServices, service)

	originalIP := net.ParseIP("192.168.1.2")
	entries := map[string]*api.MdnsEntry{
		"service1": {
			Name:       "Service 1",
			Ski:        ski,
			Identifier: "ID1",
			Register:   false, // Will be set to service auto-accept
			Addresses:  []net.IP{originalIP},
		},
	}

	mockHubReader := mocks.NewHubReaderInterface(t)
	mockHubReader.EXPECT().VisibleRemoteMdnsServicesUpdated(mock.AnythingOfType("[]api.RemoteMdnsService")).Once()
	hub.hubReader = mockHubReader

	hub.ReportMdnsEntries(entries, true)

	// Verify that the IPv4 address was patched
	expectedIP := net.ParseIP("192.168.1.100")
	if !entries["service1"].Addresses[0].Equal(expectedIP) {
		t.Errorf("Expected IP address to be patched to %v, got %v", expectedIP, entries["service1"].Addresses[0])
	}

	// Verify that auto-accept was set
	if service.AutoAccept() != false {
		t.Errorf("Expected auto-accept to be set to false, got %t", service.AutoAccept())
	}

	mockHubReader.AssertExpectations(t)
}

func TestReportMdnsEntries_ShipIDCheck_Valid(t *testing.T) {
	mockMdns := mocks.NewMdnsInterface(t)
	// Set up mock to expect AnnounceMdnsEntry call when checkAutoReannounce is triggered
	mockMdns.EXPECT().AnnounceMdnsEntry().Return(nil).Maybe()
	mockMdns.EXPECT().RequestMdnsEntries().Maybe()

	hub := newMdnsTestHub(mockMdns)

	// Step 1
	ski := "0123456789abcdef0123456789abcdefffffffff"
	shipId := "ID1"
	fingerprint := "0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF"
	service, err := api.NewServiceDetails("", fingerprint, shipId)
	assert.NoError(t, err)
	service.SetTrusted(true)                                            // Paired
	service.SetIPv4("192.168.1.100")                                    // Set IPv4 address
	service.ConnectionStateDetail().SetState(api.ConnectionStateQueued) // Queued for connection
	hub.remoteServices = append(hub.remoteServices, service)

	originalIP := net.ParseIP("192.168.1.2")
	entries := map[string]*api.MdnsEntry{
		"service1": {
			Name:       "Service 1",
			Ski:        ski,
			Identifier: shipId,
			Register:   false,
			Addresses:  []net.IP{originalIP},
		},
	}

	mockHubReader := mocks.NewHubReaderInterface(t)
	mockHubReader.EXPECT().VisibleRemoteMdnsServicesUpdated(mock.AnythingOfType("[]api.RemoteMdnsService")).Once()
	hub.hubReader = mockHubReader

	hub.ReportMdnsEntries(entries, true)

	// The announced SKI is not stored before the certificate was verified, but a dial is scheduled for it
	assert.Empty(t, service.SKI())
	hub.muxTimers.Lock()
	_, armed := hub.connectionDelayTimers[ski]
	hub.muxTimers.Unlock()
	assert.True(t, armed, "connection attempt for the announced SKI")
	hub.cancelConnectionDelayTimer(ski)

	// Step 2: try again with existing SKI (stored by a verified connection) but mDNS reports a different value
	service.SetSKI(ski)
	ski = "0123456789abcdef0123456789abcdefffffffff"
	ski2 := "0123456789abcdef0123456789abcde000000000"
	entries = map[string]*api.MdnsEntry{
		"service1": {
			Name:       "Service 1",
			Ski:        ski2,
			Identifier: "ID1",
			Register:   false,
			Addresses:  []net.IP{originalIP},
		},
	}
	mockHubReader.EXPECT().VisibleRemoteMdnsServicesUpdated(mock.AnythingOfType("[]api.RemoteMdnsService")).Once()
	hub.ReportMdnsEntries(entries, true)

	// Assert the service did not look for our SHIP ID and overwritten our previous SKI
	if service.SKI() != ski || service.SKI() == ski2 {
		t.Errorf("Expected ski not to be overwritten to the trust..")
	}

	// Step 3: invalidate SKI check
	service.SetSKI("")
	ski = "SKI1"
	entries = map[string]*api.MdnsEntry{
		"service1": {
			Name:       "Service 1",
			Ski:        ski,
			Identifier: "ID1",
			Register:   false,
			Addresses:  []net.IP{originalIP},
		},
	}
	mockHubReader.EXPECT().VisibleRemoteMdnsServicesUpdated(mock.AnythingOfType("[]api.RemoteMdnsService")).Once()
	hub.ReportMdnsEntries(entries, true)

	// Assert the service is untouched
	if len(service.SKI()) != 0 {
		t.Errorf("Expected ski to be empty.. Got ski %s", ski)
	}

	// Step 4: invalidate/no Fingerprint check
	service.SetSKI("")
	ski = "0123456789abcdef0123456789abcdefffffffff"
	fingerprint = "fp"
	service.SetFingerprint(fingerprint)
	entries = map[string]*api.MdnsEntry{
		"service1": {
			Name:       "Service 1",
			Ski:        ski,
			Identifier: "ID1",
			Register:   false,
			Addresses:  []net.IP{originalIP},
		},
	}
	mockHubReader.EXPECT().VisibleRemoteMdnsServicesUpdated(mock.AnythingOfType("[]api.RemoteMdnsService")).Once()
	hub.ReportMdnsEntries(entries, true)

	// Assert the service now is untouched
	if len(service.SKI()) != 0 {
		t.Errorf("Expected ski to be empty.. Got ski %s", ski)
	}

	// Step 5: no Ship ID check
	service.SetSKI("")
	ski = "0123456789abcdef0123456789abcdefffffffff"
	shipId = ""
	service.SetShipID(shipId)
	fingerprint = "0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF"
	service.SetFingerprint(fingerprint)
	entries = map[string]*api.MdnsEntry{
		"service1": {
			Name:       "Service 1",
			Ski:        ski,
			Identifier: shipId,
			Register:   false,
			Addresses:  []net.IP{originalIP},
		},
	}
	mockHubReader.EXPECT().VisibleRemoteMdnsServicesUpdated(mock.AnythingOfType("[]api.RemoteMdnsService")).Once()
	hub.ReportMdnsEntries(entries, true)

	// Assert the service now is untouched
	if len(service.SKI()) != 0 {
		t.Errorf("Expected ski to be empty.. Got ski %s", ski)
	}

	// Step 6: another Ship ID in mDNS check
	service.SetSKI("")
	ski = "0123456789abcdef0123456789abcdefffffffff"
	shipId = "ID1"
	shipId2 := "ID2"
	service.SetShipID(shipId)
	fingerprint = "0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF"
	service.SetFingerprint(fingerprint)
	entries = map[string]*api.MdnsEntry{
		"service1": {
			Name:       "Service 1",
			Ski:        ski,
			Identifier: shipId2,
			Register:   false,
			Addresses:  []net.IP{originalIP},
		},
	}
	mockHubReader.EXPECT().VisibleRemoteMdnsServicesUpdated(mock.AnythingOfType("[]api.RemoteMdnsService")).Once()
	hub.ReportMdnsEntries(entries, true)

	// Assert the service now is untouched
	if len(service.SKI()) != 0 {
		t.Errorf("Expected ski to be empty.. Got ski %s", ski)
	}

	mockHubReader.AssertExpectations(t)
}

func TestReportMdnsEntries_WithNonPairedTrustedService(t *testing.T) {
	mockMdns := mocks.NewMdnsInterface(t)
	mockMdns.EXPECT().AnnounceMdnsEntry().Return(nil).Maybe()
	mockMdns.EXPECT().RequestMdnsEntries().Maybe()

	hub := newMdnsTestHub(mockMdns)

	ski := "SKI1"
	service, err := api.NewServiceDetails(ski, "", "")
	assert.NoError(t, err)
	service.SetTrusted(true)                                               // Trusted but not paired through IsRemoteServiceForSKIPaired
	service.ConnectionStateDetail().SetState(api.ConnectionStateCompleted) // Not queued
	hub.remoteServices = append(hub.remoteServices, service)

	entries := map[string]*api.MdnsEntry{
		"service1": {
			Name:       "Service 1",
			Ski:        ski,
			Identifier: "ID1",
			Register:   true,
		},
	}

	mockHubReader := mocks.NewHubReaderInterface(t)
	mockHubReader.EXPECT().VisibleRemoteMdnsServicesUpdated(mock.AnythingOfType("[]api.RemoteMdnsService")).Once()
	hub.hubReader = mockHubReader

	hub.ReportMdnsEntries(entries, true)

	// Should not proceed to coordinateConnectionInitations due to the condition check
	mockHubReader.AssertExpectations(t)
}

func TestReportMdnsEntries_WithUnknownService(t *testing.T) {
	mockMdns := mocks.NewMdnsInterface(t)
	hub := newMdnsTestHub(mockMdns)

	// Don't add any services to remoteServices, so ServiceForIdentifier will return nil
	entries := map[string]*api.MdnsEntry{
		"service1": {
			Name:       "Unknown Service",
			Ski:        "UNKNOWN_SKI",
			Identifier: "ID1",
			Register:   true,
		},
	}

	mockHubReader := mocks.NewHubReaderInterface(t)
	mockHubReader.EXPECT().VisibleRemoteMdnsServicesUpdated(mock.AnythingOfType("[]api.RemoteMdnsService")).Once()
	hub.hubReader = mockHubReader

	hub.ReportMdnsEntries(entries, true)

	// Since ServiceForIdentifier returns nil, should skip to next entry
	mockHubReader.AssertExpectations(t)
}

// A dial scheduled for a trusted service must survive a report that lacks its record (enbility/ship-go#88)
func TestReportMdnsEntries_TrustedServiceSurvivesMdnsDrop(t *testing.T) {
	// keep the timer from firing during the test
	ranges := connectionInitiationDelayTimeRanges
	connectionInitiationDelayTimeRanges = []connectionInitiationDelayTimeRange{{min: 60, max: 61}}
	defer func() { connectionInitiationDelayTimeRanges = ranges }()

	mockMdns := mocks.NewMdnsInterface(t)
	hub := newMdnsTestHub(mockMdns)
	mockHubReader := mocks.NewHubReaderInterface(t)
	mockHubReader.EXPECT().VisibleRemoteMdnsServicesUpdated(mock.Anything).Times(2)
	hub.hubReader = mockHubReader

	ski := "0123456789abcdef0123456789abcdefffffffff"
	service, err := api.NewServiceDetails(ski, "", "")
	assert.NoError(t, err)
	service.SetTrusted(true)
	hub.remoteServices = append(hub.remoteServices, service)

	hub.ReportMdnsEntries(map[string]*api.MdnsEntry{ski: {Ski: ski, Identifier: "ID1"}}, true)
	defer hub.cancelConnectionDelayTimer(ski)

	hub.ReportMdnsEntries(map[string]*api.MdnsEntry{}, true)

	hub.muxTimers.Lock()
	_, timer := hub.connectionDelayTimers[ski]
	hub.muxTimers.Unlock()
	_, counter := hub.getCurrentConnectionAttemptCounter(ski)
	assert.True(t, timer, "scheduled dial cancelled")
	assert.True(t, counter, "attempt counter removed")
}

// SHIP 8.2: a node whose mDNS announcement is gone is offline and is not dialled;
// with an updated announcement it is online again
func TestReportMdnsEntries_OfflineNodeIsNotDialled(t *testing.T) {
	// keep the timer from firing during the test
	ranges := connectionInitiationDelayTimeRanges
	connectionInitiationDelayTimeRanges = []connectionInitiationDelayTimeRange{{min: 60, max: 61}}
	defer func() { connectionInitiationDelayTimeRanges = ranges }()

	// a dial would end in checkAutoReannounce, which this mock does not expect
	mockMdns := mocks.NewMdnsInterface(t)
	hub := newMdnsTestHub(mockMdns)
	mockHubReader := mocks.NewHubReaderInterface(t)
	mockHubReader.EXPECT().VisibleRemoteMdnsServicesUpdated(mock.Anything).Maybe()
	hub.hubReader = mockHubReader

	ski := "0123456789abcdef0123456789abcdefffffffff"
	service, err := api.NewServiceDetails(ski, "", "")
	assert.NoError(t, err)
	service.SetTrusted(true)
	hub.remoteServices = append(hub.remoteServices, service)

	entry := &api.MdnsEntry{Ski: ski, Identifier: "ID1"}
	present := map[string]*api.MdnsEntry{ski: entry}
	hub.ReportMdnsEntries(present, true)
	defer hub.cancelConnectionDelayTimer(ski)

	// back before the dial fires: online again
	hub.ReportMdnsEntries(map[string]*api.MdnsEntry{}, true)
	hub.ReportMdnsEntries(present, true)
	assert.False(t, hub.takeMdnsOffline(ski), "an announced node must be online")

	// still gone when the dial fires: no dial, and the next attempt starts without back-off
	hub.ReportMdnsEntries(map[string]*api.MdnsEntry{}, true)
	counter, exists := hub.getCurrentConnectionAttemptCounter(ski)
	assert.True(t, exists)
	hub.prepareConnectionInitation(ski, counter, entry)

	_, exists = hub.getCurrentConnectionAttemptCounter(ski)
	assert.False(t, exists, "an offline node must not be dialled")
}

// Create tests the cover ReportMdnsEntries implementation

// A spoofed record with a paired device's SHIP ID must not store its SKI (enbility/ship-go#83)
func TestReportMdnsEntries_SpoofedShipIDDoesNotStoreSKI(t *testing.T) {
	mockMdns := mocks.NewMdnsInterface(t)
	hub := newMdnsTestHub(mockMdns)
	mockHubReader := mocks.NewHubReaderInterface(t)
	mockHubReader.EXPECT().VisibleRemoteMdnsServicesUpdated(mock.Anything).Maybe()
	hub.hubReader = mockHubReader

	fingerprint := strings.Repeat("AB", 32)
	service, err := api.NewServiceDetails("", fingerprint, "real-ship")
	assert.NoError(t, err)
	service.SetTrusted(true)
	service.SetPairingType(api.PairingTypeAddCu)
	hub.remoteServices = append(hub.remoteServices, service)

	attackerSKI := "9999999999999999999999999999999999999999"
	hub.ReportMdnsEntries(map[string]*api.MdnsEntry{attackerSKI: {Ski: attackerSKI, Identifier: "real-ship", Path: "/ship/", Host: "x", Port: 1}}, true)
	hub.cancelConnectionDelayTimer(attackerSKI)
	assert.Empty(t, service.SKI())

	// the real device still merges into the trusted entry
	realDevice, err := api.NewServiceDetails("1111111111111111111111111111111111111111", fingerprint, "")
	assert.NoError(t, err)
	merged, err := hub.mergeOrAddService(realDevice)
	assert.NoError(t, err)
	assert.Same(t, service, merged)
}

// A paired addCu device without SKI is dialled via its mDNS record; its SKI is stored once the fingerprint matched
func TestReportMdnsEntries_AddCuStoresSKIAfterVerifiedDial(t *testing.T) {
	dutCert, toolCert := certsBySkiOrder(t)
	log := newDcEventLog()
	tool := newTestTool(t, log, toolCert, policyPassive)
	dut := newDUT(t, dutCert)

	x, err := x509.ParseCertificate(toolCert.Certificate[0])
	require.NoError(t, err)
	fingerprint, err := cert.FingerprintFromCertificate(x)
	require.NoError(t, err)
	dut.RegisterRemoteService(api.ServiceIdentity{Fingerprint: fingerprint, ShipID: "tool-ship", PairingType: api.PairingTypeAddCu})
	service := dut.serviceForTrustedShipID("tool-ship")
	require.NotNil(t, service)

	host, port := tool.address()
	portNum, err := strconv.Atoi(port)
	require.NoError(t, err)
	dut.ReportMdnsEntries(map[string]*api.MdnsEntry{tool.ski: {Ski: tool.ski, Identifier: "tool-ship", Path: "/ship/", Host: host, Port: portNum}}, true)

	log.waitFor(t, evAUpgraded, 15*time.Second)
	assert.Eventually(t, func() bool { return service.SKI() == tool.ski }, 5*time.Second, 50*time.Millisecond)
}

// An untrusted known SKI must not arm a connection delay timer or attempt counter
func TestReportMdnsEntries_UntrustedServiceNoTimer(t *testing.T) {
	mockMdns := mocks.NewMdnsInterface(t)
	hub := newMdnsTestHub(mockMdns)
	mockHubReader := mocks.NewHubReaderInterface(t)
	mockHubReader.EXPECT().VisibleRemoteMdnsServicesUpdated(mock.Anything).Maybe()
	hub.hubReader = mockHubReader

	ski := "2222222222222222222222222222222222222222"
	service, err := api.NewServiceDetails(ski, "", "")
	assert.NoError(t, err)
	hub.remoteServices = append(hub.remoteServices, service)

	hub.ReportMdnsEntries(map[string]*api.MdnsEntry{ski: {Ski: ski, Identifier: "x", Path: "/ship/", Host: "x", Port: 1}}, true)
	defer hub.cancelConnectionDelayTimer(ski)

	hub.muxTimers.Lock()
	_, timer := hub.connectionDelayTimers[ski]
	hub.muxTimers.Unlock()
	_, counter := hub.getCurrentConnectionAttemptCounter(ski)
	assert.False(t, timer, "delay timer armed")
	assert.False(t, counter, "attempt counter created")
}
