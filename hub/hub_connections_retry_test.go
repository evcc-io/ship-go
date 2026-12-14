package hub

import (
	"sync"
	"testing"
	"time"

	"github.com/evcc-io/ship-go/api"
	"github.com/evcc-io/ship-go/cert"
	"github.com/evcc-io/ship-go/mocks"
	"github.com/evcc-io/ship-go/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"
	"go.uber.org/mock/gomock"
)

func TestHubConnectionsRetrySuite(t *testing.T) {
	suite.Run(t, new(HubConnectionsRetrySuite))
}

type HubConnectionsRetrySuite struct {
	suite.Suite

	hubReader      *mocks.MockHubReaderInterface
	mdnsService    *mocks.MockMdnsInterface
	shipConnection *mocks.ShipConnectionInterface
	wsDataWriter   *mocks.WebsocketDataWriterInterface
	remoteSki      string
	sut            *Hub
}

func (s *HubConnectionsRetrySuite) BeforeTest(suiteName, testName string) {
	s.remoteSki = "remotetestski"

	ctrl := gomock.NewController(s.T())

	s.hubReader = mocks.NewMockHubReaderInterface(ctrl)
	s.hubReader.EXPECT().RemoteServiceConnected(gomock.Any()).Return().AnyTimes()
	s.hubReader.EXPECT().RemoteServiceDisconnected(gomock.Any()).Return().AnyTimes()
	s.hubReader.EXPECT().ServiceUpdated(gomock.Any()).Return().AnyTimes()
	s.hubReader.EXPECT().ServicePairingDetailUpdate(gomock.Any(), gomock.Any()).Return().AnyTimes()
	s.hubReader.EXPECT().AllowWaitingForTrust(gomock.Any()).Return(false).AnyTimes()

	s.mdnsService = mocks.NewMockMdnsInterface(ctrl)
	s.mdnsService.EXPECT().AnnounceMdnsEntry().Return(nil).AnyTimes()
	s.mdnsService.EXPECT().UnannounceMdnsEntry().Return().AnyTimes()
	s.mdnsService.EXPECT().RequestMdnsEntries().Return().AnyTimes()

	s.wsDataWriter = mocks.NewWebsocketDataWriterInterface(s.T())

	s.shipConnection = mocks.NewShipConnectionInterface(s.T())
	s.shipConnection.EXPECT().CloseConnection(mock.Anything, mock.Anything, mock.Anything).Return().Maybe()
	s.shipConnection.EXPECT().RemoteSKI().Return(s.remoteSki).Maybe()
	s.shipConnection.EXPECT().ApprovePendingHandshake().Return().Maybe()
	s.shipConnection.EXPECT().AbortPendingHandshake().Return().Maybe()
	s.shipConnection.EXPECT().DataHandler().Return(s.wsDataWriter).Maybe()
	s.shipConnection.EXPECT().ShipHandshakeState().Return(model.SmeStateComplete, nil).Maybe()

	localService, _ := api.NewServiceDetails("localSKI", "", "")
	certificate, _ := cert.CreateCertificate("unit", "org", "DE", "CN")
	var err error
	s.sut, err = newTestHub(s.hubReader, s.mdnsService, 4567, certificate, localService, nil)
	assert.NoError(s.T(), err)
}

func (s *HubConnectionsRetrySuite) AfterTest(suiteName, testName string) {
	s.mdnsService.EXPECT().Shutdown().AnyTimes()
	s.sut.Shutdown()
}

func (s *HubConnectionsRetrySuite) Test_IncreaseConnectionAttemptCounter() {
	// Test that the counter increments properly
	counter1 := s.sut.increaseConnectionAttemptCounter(s.remoteSki)
	assert.Equal(s.T(), 0, counter1)

	counter2 := s.sut.increaseConnectionAttemptCounter(s.remoteSki)
	assert.Equal(s.T(), 1, counter2)

	// Verify it exists
	currentCounter, exists := s.sut.getCurrentConnectionAttemptCounter(s.remoteSki)
	assert.True(s.T(), exists)
	assert.Equal(s.T(), 1, currentCounter)
}

func (s *HubConnectionsRetrySuite) Test_RemoveConnectionAttemptCounter() {
	s.sut.increaseConnectionAttemptCounter(s.remoteSki)
	_, exists := s.sut.connectionAttemptCounter[s.remoteSki]
	assert.Equal(s.T(), true, exists)

	s.sut.removeConnectionAttemptCounter(s.remoteSki)
	_, exists = s.sut.connectionAttemptCounter[s.remoteSki]
	assert.Equal(s.T(), false, exists)
}

func (s *HubConnectionsRetrySuite) Test_GetCurrentConnectionAttemptCounter() {
	s.sut.increaseConnectionAttemptCounter(s.remoteSki)
	_, exists := s.sut.connectionAttemptCounter[s.remoteSki]
	assert.Equal(s.T(), exists, true)
	s.sut.increaseConnectionAttemptCounter(s.remoteSki)

	value, exists := s.sut.getCurrentConnectionAttemptCounter(s.remoteSki)
	assert.Equal(s.T(), 1, value)
	assert.Equal(s.T(), true, exists)
}

func (s *HubConnectionsRetrySuite) Test_ConnectionAttemptRunning() {
	s.sut.setConnectionAttemptRunning(s.remoteSki, true)
	status := s.sut.isConnectionAttemptRunning(s.remoteSki)
	assert.Equal(s.T(), true, status)
	s.sut.setConnectionAttemptRunning(s.remoteSki, false)
	status = s.sut.isConnectionAttemptRunning(s.remoteSki)
	assert.Equal(s.T(), false, status)
}

// coordinateConnectionInitations must not leave per-SKI state behind when the service entry is
// gone. UnregisterRemoteService removes the entry concurrently with mDNS processing; if the
// attempt flag stayed set, no timer would ever clear it and the SKI would be blocked from
// connecting until the process restarts.
func (s *HubConnectionsRetrySuite) Test_CoordinateConnectionInitations_UnknownService() {
	ski := "unknownski"
	entry := &api.MdnsEntry{Ski: ski}

	s.sut.coordinateConnectionInitations(ski, entry)

	assert.False(s.T(), s.sut.isConnectionAttemptRunning(ski),
		"the attempt flag must not stay set when no service entry exists")

	_, exists := s.sut.getCurrentConnectionAttemptCounter(ski)
	assert.False(s.T(), exists,
		"the attempt counter must not be raised when no connection is attempted")
}

// After an unregister/register cycle the SKI must still be able to connect. Before the fix the
// unregistered round left the attempt flag set, and every later round returned early.
func (s *HubConnectionsRetrySuite) Test_CoordinateConnectionInitations_AfterReregister() {
	ski := "reregisterski"
	entry := &api.MdnsEntry{Ski: ski}

	// mDNS processing hits the SKI while its service entry is gone
	s.sut.coordinateConnectionInitations(ski, entry)

	// the service is registered again afterwards
	service, err := api.NewServiceDetails(ski, "", "")
	assert.NoError(s.T(), err)
	_, err = s.sut.mergeOrAddService(service)
	assert.NoError(s.T(), err)

	s.sut.coordinateConnectionInitations(ski, entry)

	assert.True(s.T(), s.sut.isConnectionAttemptRunning(ski),
		"a registered service must be able to start a connection attempt again")
	s.sut.cancelConnectionDelayTimer(ski)
}

func (s *HubConnectionsRetrySuite) Test_RegisterRemoteServiceResetsBackoff() {
	s.sut.hasStarted = true

	// simulate an accumulated backoff with a pending delay timer
	s.sut.increaseConnectionAttemptCounter(s.remoteSki)
	s.sut.increaseConnectionAttemptCounter(s.remoteSki)
	s.sut.setConnectionAttemptRunning(s.remoteSki, true)
	s.sut.storeConnectionDelayTimer(s.remoteSki, newConnectionDelayTimer(time.Minute, func() {}))

	s.sut.RegisterRemoteService(api.NewServiceIdentity(s.remoteSki, "", ""))

	_, exists := s.sut.getCurrentConnectionAttemptCounter(s.remoteSki)
	assert.False(s.T(), exists)
	assert.False(s.T(), s.sut.isConnectionAttemptRunning(s.remoteSki))

	s.sut.muxTimers.Lock()
	_, timerExists := s.sut.connectionDelayTimers[s.remoteSki]
	s.sut.muxTimers.Unlock()
	assert.False(s.T(), timerExists)
}

// Retry state is keyed by normalized SKI; a ServiceIdentity literal may carry
// the SKI as printed (upper case, separators).
func (s *HubConnectionsRetrySuite) Test_RegisterUnregister_ResetRetryStateForRawSKI() {
	ski := "3333333333333333333333333333333333333333"
	rawSKI := "3333 3333 3333 3333 3333 3333 3333 3333 3333 3333"

	s.sut.increaseConnectionAttemptCounter(ski)
	s.sut.UnregisterRemoteService(api.ServiceIdentity{SKI: rawSKI})
	_, exists := s.sut.getCurrentConnectionAttemptCounter(ski)
	assert.False(s.T(), exists, "unregister must reset the counter of the normalized SKI")

	s.sut.hasStarted = true
	s.sut.increaseConnectionAttemptCounter(ski)
	s.sut.RegisterRemoteService(api.ServiceIdentity{SKI: rawSKI})
	_, exists = s.sut.getCurrentConnectionAttemptCounter(ski)
	assert.False(s.T(), exists, "register must reset the counter of the normalized SKI")
}

// A delay timer can fire before coordinateConnectionInitations gets to store it. Its callback
// has then cleared the attempt flag already, and a later attempt may have stored its own timer.
// Storing the fired timer must leave that newer timer alone: stopping it would leave the attempt
// flag set with nothing left to clear it.
func (s *HubConnectionsRetrySuite) Test_StoreConnectionDelayTimer_FiredTimerKeepsNewer() {
	fired := newConnectionDelayTimer(0, func() {})
	assert.Eventually(s.T(), fired.fired.Load, time.Second, time.Millisecond)

	// the newer attempt
	s.sut.setConnectionAttemptRunning(s.remoteSki, true)
	newer := newConnectionDelayTimer(time.Minute, func() {})
	s.sut.storeConnectionDelayTimer(s.remoteSki, newer)

	s.sut.storeConnectionDelayTimer(s.remoteSki, fired)

	s.sut.muxTimers.Lock()
	stored := s.sut.connectionDelayTimers[s.remoteSki]
	s.sut.muxTimers.Unlock()
	assert.Same(s.T(), newer, stored, "the pending timer of the newer attempt must stay stored")

	// cancelling only clears the flag when it stopped a pending timer
	s.sut.cancelConnectionDelayTimer(s.remoteSki)
	assert.False(s.T(), s.sut.isConnectionAttemptRunning(s.remoteSki),
		"cancel must clear the attempt flag: the newer timer must still be pending")
}

// Checking and setting the attempt flag must be one step, otherwise concurrent mDNS reports
// start several attempts for one SKI and each one raises the delay counter.
// The race is rare per round, so the round is repeated with the SKI reset in between.
func (s *HubConnectionsRetrySuite) Test_CoordinateConnectionInitations_Concurrent() {
	// keep the delay timers from firing during the test: a fired timer clears the attempt
	// flag and allows a second, legitimate attempt. Two entries, as the counter is clamped
	// to len-1.
	ranges := connectionInitiationDelayTimeRanges
	connectionInitiationDelayTimeRanges = []connectionInitiationDelayTimeRange{{min: 60, max: 61}, {min: 60, max: 61}}
	defer func() { connectionInitiationDelayTimeRanges = ranges }()

	ski := "concurrentski"
	service, err := api.NewServiceDetails(ski, "", "")
	assert.NoError(s.T(), err)
	_, err = s.sut.mergeOrAddService(service)
	assert.NoError(s.T(), err)

	for range 20000 {
		var wg sync.WaitGroup
		start := make(chan struct{})
		for range 10 {
			wg.Go(func() {
				<-start
				s.sut.coordinateConnectionInitations(ski, &api.MdnsEntry{Ski: ski})
			})
		}
		close(start)
		wg.Wait()

		counter, exists := s.sut.getCurrentConnectionAttemptCounter(ski)
		s.sut.cancelConnectionDelayTimer(ski)
		s.sut.removeConnectionAttemptCounter(ski)
		if !assert.True(s.T(), exists) ||
			!assert.Equal(s.T(), 0, counter, "only one attempt may be started") {
			return
		}
	}
}
