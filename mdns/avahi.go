package mdns

import (
	"fmt"
	"math/rand"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/enbility/go-avahi"
	"github.com/evcc-io/ship-go/api"
	"github.com/evcc-io/ship-go/logging"
)

type mdnsServiceData struct {
	// the service name
	Name string
	// the service port
	Port int
	// the service txt
	Txt []string
}

// instanceData holds service instance information for cleanup
type instanceData struct {
	ServiceType string
	ServiceName string
	Port        int
	Txt         []string
}

type AvahiProvider struct {
	ifaceIndexes []int32

	avServer         avahi.ServerInterface
	avBrowser        avahi.ServiceBrowserInterface // For _ship._tcp browsing
	avPairingBrowser avahi.ServiceBrowserInterface // For _shippairing._tcp browsing

	autoReconnect   bool
	manualShutdown  bool
	setupSuccessful bool
	listenerRunning bool

	pairingMode api.PairingMode // The pairing mode

	resolveCB api.MdnsResolveCB

	// Used to store the service elements and address for each service instance, so that we can recall them when it is removed
	serviceElements map[string]avahiServiceInstance

	shutdownChan                      chan struct{}
	addServiceChan, removeServiceChan chan avahi.Service

	// One EntryGroup per service instance - fixes architectural flaw
	instanceEntryGroups map[string]avahi.EntryGroupInterface // instanceID -> dedicated EntryGroup
	instanceStates      map[string]*mdnsServiceData          // instanceID -> service data

	// Instance management for the new interface
	instanceCounter  int
	serviceInstances map[string]*instanceData // instanceID -> service data

	mux sync.Mutex
	// muxIface guards ifaceIndexes only, deliberately not mux.
	//
	// Announce, Start, Shutdown and attemptReconnect all hold mux across blocking D-Bus
	// round trips, and chanListener needs the interface indexes for every browsed service.
	// With one shared lock that closes a deadlock cycle (#78): the announcing goroutine
	// holds mux inside EntryGroupNew, chanListener waits for mux in getIfaceIndexes, and
	// the Avahi signal loop is parked sending into the browse channel chanListener would
	// drain - so the D-Bus reply that would release mux can never be delivered. Keeping
	// the indexes on their own lock takes chanListener out of that cycle.
	muxIface sync.RWMutex
	muxEl    sync.RWMutex // used for serviceElements

	// Prevent multiple reconnection goroutines
	reconnectInProgress bool
	reconnectMux        sync.Mutex
}

func NewAvahiProvider(ifaceIndexes []int32) *AvahiProvider {
	return &AvahiProvider{
		avServer:            avahi.ServerNew(),
		setupSuccessful:     false,
		ifaceIndexes:        ifaceIndexes,
		serviceElements:     make(map[string]avahiServiceInstance),
		instanceEntryGroups: make(map[string]avahi.EntryGroupInterface), // One per instance
		instanceStates:      make(map[string]*mdnsServiceData),          // One per instance
		instanceCounter:     0,
		serviceInstances:    make(map[string]*instanceData),
	}
}

// avahiServiceInstance is a discovered service on one interface and protocol
type avahiServiceInstance struct {
	elements map[string]string
	address  net.IP
}

// UpdateInterfaces updates the interface indexes in a thread-safe manner.
// AvahiProvider uses ifaceIndexes; ifaces is ignored.
func (a *AvahiProvider) UpdateInterfaces(_ []net.Interface, ifaceIndexes []int32) {
	a.muxIface.Lock()
	defer a.muxIface.Unlock()
	a.ifaceIndexes = ifaceIndexes
}

// getIfaceIndexes returns a copy of the interface indexes in a thread-safe manner
func (a *AvahiProvider) getIfaceIndexes() []int32 {
	a.muxIface.RLock()
	defer a.muxIface.RUnlock()
	// Return a copy to avoid race conditions
	indexesCopy := make([]int32, len(a.ifaceIndexes))
	copy(indexesCopy, a.ifaceIndexes)
	return indexesCopy
}

// AvahiProvider implements the standard MdnsProviderInterface
// For multi-service support, wrap with MultiServiceAdapter
var _ api.MdnsProviderInterface = (*AvahiProvider)(nil)

func (a *AvahiProvider) Start(pairingMode api.PairingMode, autoReconnect bool, cb api.MdnsResolveCB) bool {
	a.mux.Lock()
	defer a.mux.Unlock()

	a.manualShutdown = false

	return a.start(pairingMode, autoReconnect, cb)
}

// start requires a.mux to be held
func (a *AvahiProvider) start(pairingMode api.PairingMode, autoReconnect bool, cb api.MdnsResolveCB) bool {
	a.pairingMode = pairingMode
	a.autoReconnect = autoReconnect
	a.resolveCB = cb

	err := a.avServer.Setup(a.avahiCallback)
	if err != nil {
		return false
	}
	a.setupSuccessful = true
	if a.shutdownChan == nil {
		// Buffered (capacity 1) so Shutdown()'s send below never blocks
		// while holding a.mux. If chanListener is busy inside
		// processService (e.g. parked in a dBus call like ResolveService,
		// or contending for a.mux via getIfaceIndexes), an unbuffered
		// send would create a lock/channel deadlock cycle: Shutdown holds
		// a.mux and waits for the send to complete, while chanListener
		// cannot return to its select to receive until it either finishes
		// processService or acquires a.mux -- both of which Shutdown is
		// blocking.
		a.shutdownChan = make(chan struct{}, 1)
	}
	if a.addServiceChan == nil {
		a.addServiceChan = make(chan avahi.Service)
	}
	if a.removeServiceChan == nil {
		a.removeServiceChan = make(chan avahi.Service)
	}

	a.avServer.Start()

	if _, err := a.avServer.GetAPIVersion(); err != nil {
		a.avServer.Shutdown()
		return false
	}

	// the new browsers report all existing service instances again,
	// so drop instances of a previous browser whose remove events will never arrive
	a.muxEl.Lock()
	a.serviceElements = make(map[string]avahiServiceInstance)
	a.muxEl.Unlock()

	// instead of limiting search on specific allowed interfaces, we allow all and filter the results
	// Browse for _ship._tcp services
	avBrowser, err := a.avServer.ServiceBrowserNew(a.addServiceChan, a.removeServiceChan, avahi.InterfaceUnspec, avahi.ProtoUnspec, shipZeroConfServiceType, shipZeroConfDomain, 0)
	if err != nil || avBrowser == nil {
		a.avServer.Shutdown()
		return false
	}
	a.avBrowser = avBrowser

	if pairingMode == api.PairingModeListener || pairingMode == api.PairingModeBoth {
		// Also browse for _shippairing._tcp services
		avPairingBrowser, err := a.avServer.ServiceBrowserNew(a.addServiceChan, a.removeServiceChan, avahi.InterfaceUnspec, avahi.ProtoUnspec, shipPairingZeroConfServiceType, shipZeroConfDomain, 0)
		if err != nil || avPairingBrowser == nil {
			// If pairing browser fails, log but don't fail completely
			logging.Log().Debug("mdns: avahi - failed to create pairing browser, pairing discovery disabled", err)
			// Continue without pairing support
		} else {
			a.avPairingBrowser = avPairingBrowser
		}
	}

	// autoReconnect is only called with false if the systems does not know if
	// avahi should be used in the first place.
	// but if it was found and therefor being used, it should automatically reconnect once disconnected
	if !autoReconnect {
		a.autoReconnect = true
	}

	if !a.listenerRunning {
		a.listenerRunning = true
		// Capture channels for the goroutine so it does not read the
		// provider fields directly. This avoids a data race with
		// Shutdown() nilling a.shutdownChan / a.addServiceChan /
		// a.removeServiceChan after closing them.
		go a.chanListener(cb, a.shutdownChan, a.addServiceChan, a.removeServiceChan)
	}

	return true
}

func (a *AvahiProvider) Shutdown() {
	a.mux.Lock()
	a.manualShutdown = true

	if !a.setupSuccessful {
		a.mux.Unlock()
		return
	}

	// when shutting down on purpose, do not try to reconnect
	a.autoReconnect = false
	if a.avBrowser != nil {
		a.avServer.ServiceBrowserFree(a.avBrowser)
		a.avBrowser = nil

		if a.listenerRunning {
			// stop the currently running resolve
			a.shutdownChan <- struct{}{}
		}
	}
	// Also free the pairing browser if it exists
	if a.avPairingBrowser != nil {
		a.avServer.ServiceBrowserFree(a.avPairingBrowser)
		a.avPairingBrowser = nil
	}
	a.listenerRunning = false
	if a.shutdownChan != nil {
		close(a.shutdownChan)
		a.shutdownChan = nil
	}
	if a.addServiceChan != nil {
		close(a.addServiceChan)
		a.addServiceChan = nil
	}
	if a.removeServiceChan != nil {
		close(a.removeServiceChan)
		a.removeServiceChan = nil
	}
	a.mux.Unlock()

	// Wait for any reconnection goroutine to stop
	for {
		a.reconnectMux.Lock()
		inProgress := a.reconnectInProgress
		a.reconnectMux.Unlock()

		if !inProgress {
			break
		}

		logging.Log().Debug("mdns: avahi - waiting for reconnection goroutine to stop")
		time.Sleep(100 * time.Millisecond)
	}

	// Unannounce all service instances
	a.mux.Lock()
	instancesToRemove := make([]string, 0, len(a.serviceInstances))
	for instanceID := range a.serviceInstances {
		instancesToRemove = append(instancesToRemove, instanceID)
	}
	a.mux.Unlock()

	for _, instanceID := range instancesToRemove {
		_ = a.UnannounceService(instanceID)
	}

	a.mux.Lock()
	defer a.mux.Unlock()

	a.avServer.Shutdown()
}

func (a *AvahiProvider) avahiCallback(event avahi.Event) {
	a.mux.Lock()
	// if there is a manual shutdown, we do not want to reconnect
	if a.manualShutdown || !a.autoReconnect || event != avahi.Disconnected {
		a.mux.Unlock()
		return
	}

	logging.Log().Debug("mdns: avahi - disconnected")

	// the server was shutdown, set it to nil so we don't try to call free functions
	// on shutting down a currently running resolve
	cb := a.resolveCB

	// Keep instanceEntryGroups: the stale entry group objects will be freed in
	// attemptReconnect after the new entry group is committed (create-then-swap).
	// Freeing them here (before reconnect) would be premature and could race with
	// the reconnect goroutine.

	a.mux.Unlock()

	// Prevent multiple reconnection goroutines
	a.reconnectMux.Lock()
	if a.reconnectInProgress {
		a.reconnectMux.Unlock()
		logging.Log().Debug("mdns: avahi - reconnection already in progress")
		return
	}
	a.reconnectInProgress = true
	a.reconnectMux.Unlock()

	// try to reconnect until successull
	go a.attemptReconnect(cb)
}

// attempt to reconnect to the avahi daemon with exponential backoff
func (a *AvahiProvider) attemptReconnect(cb api.MdnsResolveCB) {
	defer func() {
		// Clear the reconnection flag when done
		a.reconnectMux.Lock()
		a.reconnectInProgress = false
		a.reconnectMux.Unlock()
	}()

	baseDelay := time.Second
	maxDelay := 30 * time.Second // Maximum 30 seconds between attempts
	currentDelay := baseDelay
	attempt := 0

	for {
		a.mux.Lock()
		if a.manualShutdown {
			a.mux.Unlock()
			return
		}
		a.mux.Unlock()

		// Wait with exponential backoff
		time.Sleep(currentDelay)
		attempt++

		logging.Log().Tracef("mdns: avahi - reconnection attempt %d (delay: %v)", attempt, currentDelay)

		// check and restart under one lock so a concurrent Shutdown is never undone
		a.mux.Lock()
		if a.manualShutdown {
			a.mux.Unlock()
			return
		}
		started := a.start(a.pairingMode, true, cb)
		a.mux.Unlock()

		if !started {
			// Exponential backoff with jitter
			currentDelay = currentDelay * 2
			// Add jitter (±10%)
			// Using math/rand is appropriate here for non-cryptographic timing jitter
			jitter := time.Duration(float64(currentDelay) * 0.1 * (2*rand.Float64() - 1)) //nolint:gosec
			currentDelay = currentDelay + jitter
			if currentDelay > maxDelay {
				currentDelay = maxDelay
			}
			continue
		}

		logging.Log().Debug("mdns: avahi - reconnected successfully")

		// Restore all services from serviceStates
		a.mux.Lock()
		statesToRestore := make(map[string]*mdnsServiceData)
		for instanceID, serviceState := range a.instanceStates {
			statesToRestore[instanceID] = serviceState
		}
		a.mux.Unlock()

		for instanceID := range statesToRestore {
			// re-announce under the same instance ID, unless it was unannounced meanwhile
			a.mux.Lock()
			serviceState, exists := a.instanceStates[instanceID]
			instanceInfo, ok := a.serviceInstances[instanceID]
			if !exists || !ok {
				a.mux.Unlock()
				continue
			}
			entryGroup, err := a.newEntryGroup(instanceID, instanceInfo.ServiceType, serviceState.Name, serviceState.Port, serviceState.Txt)
			if err != nil {
				a.mux.Unlock()
				logging.Log().Debugf("mdns: avahi - error re-announcing service %s: %v", serviceState.Name, err)
				continue
			}
			// create-then-swap: release the stale (disconnected-server) entry group
			if oldEG, ok := a.instanceEntryGroups[instanceID]; ok {
				a.avServer.EntryGroupFree(oldEG)
			}
			a.instanceEntryGroups[instanceID] = entryGroup
			a.mux.Unlock()
		}

		return
	}
}

// listen to service changes and shutdown.
// shutdownChan, addServiceChan and removeServiceChan are passed in so this
// goroutine never reads the provider fields directly -- Shutdown() is free
// to close and nil those fields without racing against this select.
func (a *AvahiProvider) chanListener(
	cb api.MdnsResolveCB,
	shutdownChan chan struct{},
	addServiceChan, removeServiceChan chan avahi.Service,
) {
	for {
		select {
		case <-shutdownChan:
			return
		case service := <-addServiceChan:
			if err := a.processService(service, false, cb); err != nil {
				logging.Log().Debug("mdns: avahi -", err)
			}
		case service := <-removeServiceChan:
			if err := a.processService(service, true, cb); err != nil {
				logging.Log().Debug("mdns: avahi -", err)
			}
		}
	}
}

// process an avahi mDNS service
// as avahi returns a service per interface, we need to combine them
func (a *AvahiProvider) processService(service avahi.Service, remove bool, cb api.MdnsResolveCB) error {
	// a remove is processed for any interface, otherwise an instance of an
	// interface that left the allowed list in the meantime would stay forever
	if remove {
		return a.processRemovedService(service, cb)
	}

	// check if the service is within the allowed list
	// Get a thread-safe copy of interface indexes
	ifaceIndexes := a.getIfaceIndexes()
	allow := false
	if len(ifaceIndexes) == 1 && ifaceIndexes[0] == avahi.InterfaceUnspec {
		allow = true
	} else {
		for _, iface := range ifaceIndexes {
			if service.Interface == iface {
				allow = true
				break
			}
		}
	}

	if !allow {
		return fmt.Errorf("ignoring service as its interface is not in the allowed list: %s", service.Name)
	}

	// resolve the new service
	resolved, err := a.avServer.ResolveService(service.Interface, service.Protocol, service.Name, service.Type, service.Domain, avahi.ProtoUnspec, 0)
	if err != nil {
		return fmt.Errorf("error resolving service: %s error: %w", service.Name, err)
	}

	return a.processAddedService(resolved, cb)
}

func (a *AvahiProvider) processRemovedService(service avahi.Service, cb api.MdnsResolveCB) error {
	logging.Log().Tracef("mdns: avahi - process remove service: %v", service)

	// avahi reports a service instance per interface and protocol,
	// the service is only gone once all of its instances are removed
	key := getServiceUniqueKey(service)
	servicePrefix := fmt.Sprintf("%s-%s-%s-", service.Name, service.Type, service.Domain)

	a.muxEl.Lock()
	instance, known := a.serviceElements[key]
	delete(a.serviceElements, key)
	remaining, addressInUse := false, false
	for k, other := range a.serviceElements {
		if strings.HasPrefix(k, servicePrefix) {
			remaining = true
			addressInUse = addressInUse || other.address.Equal(instance.address)
		}
	}
	a.muxEl.Unlock()

	if !known {
		return nil
	}

	if !remaining {
		cb(instance.elements, service.Name, service.Host, service.Type, nil, -1, true)
	} else if !addressInUse && strings.EqualFold(service.Type, shipZeroConfServiceType) {
		// the service stays, but is no longer reachable at the address of this instance
		// only SHIP entries hold addresses, a pairing entry would be removed as a whole
		cb(instance.elements, service.Name, service.Host, service.Type, []net.IP{instance.address}, -1, true)
	}

	return nil
}

func (a *AvahiProvider) processAddedService(service avahi.Service, cb api.MdnsResolveCB) error {
	// convert [][]byte to []string manually
	var txt []string
	for _, element := range service.Txt {
		txt = append(txt, string(element))
	}
	elements, uniqueKeys := parseTxt(txt)
	if !uniqueKeys {
		return fmt.Errorf("duplicate keys in txt record: %v", txt)
	}

	// avahi does not keep the wire order of TXT strings, so "txtvers must be
	// the first key" (Pairing Service 5.4) is only enforced by the zeroconf provider

	logging.Log().Trace("mdns: avahi - process add service:", service.Name, service.Type, service.Domain, service.Host, service.Address, service.Port, elements)

	address := net.ParseIP(service.Address)
	// if the address can not be used, ignore the entry
	if address == nil || address.IsUnspecified() {
		return fmt.Errorf("service provides unusable address: %s", service.Name)
	}

	// add the elements to the map
	a.muxEl.Lock()
	a.serviceElements[getServiceUniqueKey(service)] = avahiServiceInstance{elements: elements, address: address}
	a.muxEl.Unlock()

	cb(elements, service.Name, service.Host, service.Type, []net.IP{address}, int(service.Port), false)

	return nil
}

// Create a unique key for a ship service
func getServiceUniqueKey(service avahi.Service) string {
	return fmt.Sprintf("%s-%s-%s-%d-%d", service.Name, service.Type, service.Domain, service.Protocol, service.Interface)
}

/* Enhanced Provider Interface Implementation - TDD Stubs */

// AnnounceService announces a specific service type and returns an instance ID
func (a *AvahiProvider) AnnounceService(serviceType, serviceName string, port int, txt []string) (string, error) {
	// Use existing announcement logic but with configurable service type
	// This extends the current Announce() method to support different service types

	a.mux.Lock()
	defer a.mux.Unlock()

	if a.avServer == nil {
		return "", api.ErrServiceNotStarted
	}

	// Generate unique instance ID first
	a.instanceCounter++
	instanceID := strconv.Itoa(a.instanceCounter)

	entryGroup, err := a.newEntryGroup(instanceID, serviceType, serviceName, port, txt)
	if err != nil {
		return "", err
	}
	a.instanceEntryGroups[instanceID] = entryGroup

	// Store service data for this instance only after successful commit
	a.instanceStates[instanceID] = &mdnsServiceData{
		Name: serviceName,
		Port: port,
		Txt:  txt,
	}

	// Store instance mapping for cleanup
	a.serviceInstances[instanceID] = &instanceData{
		ServiceType: serviceType,
		ServiceName: serviceName,
		Port:        port,
		Txt:         txt,
	}

	return instanceID, nil
}

// newEntryGroup creates and commits a dedicated EntryGroup for one instance, requires a.mux to be held
func (a *AvahiProvider) newEntryGroup(instanceID, serviceType, serviceName string, port int, txt []string) (avahi.EntryGroupInterface, error) {
	entryGroup, err := a.avServer.EntryGroupNew()
	if err != nil {
		return nil, fmt.Errorf("failed to create entry group for instance %s: %w", instanceID, err)
	}

	// Convert TXT records to Avahi format ([][]byte)
	btxt := make([][]byte, len(txt))
	for i, t := range txt {
		btxt[i] = []byte(t)
	}

	// Add service to the dedicated EntryGroup
	// Note: For _shippairing._tcp, we use the same port as the SHIP server since pairing connects to the same WebSocket endpoint
	for _, iface := range a.getIfaceIndexes() {
		err := entryGroup.AddService(iface, avahi.ProtoUnspec, 0, serviceName, serviceType, shipZeroConfDomain, "", uint16(port), btxt) // #nosec G115
		if err != nil {
			// Clean up the EntryGroup we just created since AddService failed
			a.avServer.EntryGroupFree(entryGroup)
			return nil, fmt.Errorf("failed to add %s service: %w", serviceType, err)
		}

		if err := setAvahiServiceTTL(entryGroup, iface, serviceName, serviceType, btxt); err != nil {
			a.avServer.EntryGroupFree(entryGroup)
			return nil, fmt.Errorf("failed to set %s record TTL: %w", serviceType, err)
		}
	}

	// Commit the EntryGroup
	if err := entryGroup.Commit(); err != nil {
		// Clean up the EntryGroup we just created since Commit failed
		a.avServer.EntryGroupFree(entryGroup)
		return nil, fmt.Errorf("failed to commit %s service: %w", serviceType, err)
	}

	return entryGroup, nil
}

// updateServiceTxt changes the TXT record of an announced instance in place
func (a *AvahiProvider) updateServiceTxt(instanceID string, txt []string) error {
	a.mux.Lock()
	defer a.mux.Unlock()

	entryGroup, ok := a.instanceEntryGroups[instanceID]
	instance, exists := a.serviceInstances[instanceID]
	state, stored := a.instanceStates[instanceID]
	if !ok || !exists || !stored {
		return fmt.Errorf("instance %s not found", instanceID)
	}

	btxt := make([][]byte, len(txt))
	for i, t := range txt {
		btxt[i] = []byte(t)
	}

	for _, iface := range a.getIfaceIndexes() {
		// not UpdateServiceTxt: avahi would publish the new TXT record with its 4500 s default TTL
		if err := setAvahiServiceTxt(entryGroup, iface, instance.ServiceName, avahiTypeLabels(instance.ServiceType), btxt); err != nil {
			return fmt.Errorf("failed to update %s TXT record: %w", instance.ServiceType, err)
		}
	}

	// keep the reconnect data current
	instance.Txt = txt
	state.Txt = txt

	return nil
}

// UnannounceService removes a service instance by its instance ID
func (a *AvahiProvider) UnannounceService(instanceID string) error {
	a.mux.Lock()
	defer a.mux.Unlock()

	// Look up instance data
	_, exists := a.serviceInstances[instanceID]
	if !exists {
		return api.ErrPairingNotActive
	}

	// Shutdown the dedicated EntryGroup for this instance
	if entryGroup, entryExists := a.instanceEntryGroups[instanceID]; entryExists {
		a.avServer.EntryGroupFree(entryGroup)
		delete(a.instanceEntryGroups, instanceID)
	}

	// Clean up instance state
	delete(a.instanceStates, instanceID)

	// Clean up instance mapping
	delete(a.serviceInstances, instanceID)

	return nil
}

// SHIP Pairing Service 5.3: the mDNS TTL SHOULD be 120 s. AddService has no TTL argument, so avahi
// publishes the SRV record with 120 s but the PTR and TXT records with AVAHI_DEFAULT_TTL (4500 s).
// These are overwritten in place with AddRecord(PublishUpdate), which replaces the existing entry of
// the same group instead of adding a second one.
const (
	avahiRecordTTL = 120
	dnsClassIN     = 1
	dnsTypePTR     = 12
	dnsTypeTXT     = 16
)

// setAvahiServiceTTL republishes the PTR, service enumeration PTR and TXT records created by AddService with avahiRecordTTL
func setAvahiServiceTTL(eg avahi.EntryGroupInterface, iface int32, name, serviceType string, txt [][]byte) error {
	typeLabels := avahiTypeLabels(serviceType)
	enumLabels := append([]string{"_services", "_dns-sd", "_udp"}, avahiTypeLabels("")...)

	// same flags (none) as avahi's own PTR records
	if err := eg.AddRecord(iface, avahi.ProtoUnspec, avahi.PublishUpdate, strings.Join(typeLabels, "."), dnsClassIN, dnsTypePTR, avahiRecordTTL, dnsWireName(append([]string{name}, typeLabels...))); err != nil {
		return err
	}
	if err := eg.AddRecord(iface, avahi.ProtoUnspec, avahi.PublishUpdate, strings.Join(enumLabels, "."), dnsClassIN, dnsTypePTR, avahiRecordTTL, dnsWireName(typeLabels)); err != nil {
		return err
	}

	return setAvahiServiceTxt(eg, iface, name, typeLabels, txt)
}

// setAvahiServiceTxt replaces the TXT record of a service with the same flags avahi's UpdateServiceTxt uses, but with avahiRecordTTL
func setAvahiServiceTxt(eg avahi.EntryGroupInterface, iface int32, name string, typeLabels []string, txt [][]byte) error {
	var rdata []byte
	if len(txt) == 0 {
		rdata = []byte{0} // RFC 6763 6.1 empty TXT record; avahi rejects empty rdata
	}
	for _, t := range txt {
		t = t[:min(len(t), 255)] // avahi truncates TXT strings the same way
		rdata = append(append(rdata, byte(len(t))), t...)
	}

	recordName := avahiEscapeLabel(name) + "." + strings.Join(typeLabels, ".")
	return eg.AddRecord(iface, avahi.ProtoUnspec, avahi.PublishUnique|avahi.PublishUpdate, recordName, dnsClassIN, dnsTypeTXT, avahiRecordTTL, rdata)
}

// avahiTypeLabels returns the DNS labels of serviceType in shipZeroConfDomain
func avahiTypeLabels(serviceType string) []string {
	return strings.FieldsFunc(serviceType+"."+shipZeroConfDomain, func(r rune) bool { return r == '.' })
}

// dnsWireName encodes labels as an uncompressed DNS name (RFC 1035 3.1)
func dnsWireName(labels []string) []byte {
	var b []byte
	for _, l := range labels {
		b = append(append(b, byte(len(l))), l...)
	}
	return append(b, 0)
}

// avahiEscapeLabel mirrors avahi_escape_label so the record name matches the one AddService built
func avahiEscapeLabel(s string) string {
	var b strings.Builder
	for _, c := range []byte(s) {
		switch {
		case c == '.' || c == '\\':
			b.WriteByte('\\')
			b.WriteByte(c)
		case c == '_' || c == '-' || (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z'):
			b.WriteByte(c)
		default:
			fmt.Fprintf(&b, "\\%03d", c)
		}
	}
	return b.String()
}
