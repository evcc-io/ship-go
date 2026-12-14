package mdns

import (
	"bytes"
	"errors"
	"maps"
	"net"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/enbility/go-avahi"
	mocks "github.com/enbility/go-avahi/mocks"
	"github.com/evcc-io/ship-go/api"
	"github.com/evcc-io/ship-go/logging"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"
)

func TestAvahi(t *testing.T) {
	suite.Run(t, new(AvahiSuite))
}

type AvahiSuite struct {
	suite.Suite

	sut                 *AvahiProvider
	avahiMock           *mocks.ServerInterface
	serviceBrowserMock  *mocks.ServiceBrowserInterface
	entryGroupMock      *mocks.EntryGroupInterface
	serviceResolverMock *mocks.ServiceResolverInterface
}

func (a *AvahiSuite) BeforeTest(suiteName, testName string) {
	a.sut = NewAvahiProvider([]int32{1})
	assert.NotNil(a.T(), a.sut)

	a.avahiMock = mocks.NewServerInterface(a.T())
	a.serviceBrowserMock = mocks.NewServiceBrowserInterface(a.T())
	a.entryGroupMock = mocks.NewEntryGroupInterface(a.T())
	expectAvahiTTLRecords(a.entryGroupMock)
	a.serviceResolverMock = mocks.NewServiceResolverInterface(a.T())

	a.sut.avServer = a.avahiMock
}

func (a *AvahiSuite) AfterTest(suiteName, testName string) {
}

func processMdnsEntry(elements map[string]string, name, host, service string, addresses []net.IP, port int, remove bool) {
}

func (a *AvahiSuite) Test_Avahi() {
	someError := errors.New("some error")

	a.avahiMock.EXPECT().Setup(mock.Anything).Return(someError).Once()
	success := a.sut.Start(api.PairingModeListener, false, nil)
	assert.False(a.T(), success)

	a.avahiMock.EXPECT().Setup(mock.Anything).Return(nil).Once()
	a.avahiMock.EXPECT().Start().Return().Once()
	a.avahiMock.EXPECT().GetAPIVersion().Return(0, someError).Once()
	a.avahiMock.EXPECT().Shutdown().Return().Once()
	success = a.sut.Start(api.PairingModeListener, false, nil)
	assert.False(a.T(), success)

	a.avahiMock.EXPECT().Setup(mock.Anything).Return(nil).Once()
	a.avahiMock.EXPECT().Start().Return().Once()
	a.avahiMock.EXPECT().GetAPIVersion().Return(0, nil).Once()
	a.avahiMock.EXPECT().ServiceBrowserNew(
		mock.AnythingOfType("chan avahi.Service"),
		mock.AnythingOfType("chan avahi.Service"),
		int32(-1), int32(-1),
		shipZeroConfServiceType, shipZeroConfDomain,
		uint32(0)).Return(nil, someError).Once()
	a.avahiMock.EXPECT().Shutdown().Return().Once()
	success = a.sut.Start(api.PairingModeListener, false, nil)
	assert.False(a.T(), success)

	a.avahiMock.EXPECT().Setup(mock.Anything).Return(nil).Once()
	a.avahiMock.EXPECT().Start().Return().Once()
	a.avahiMock.EXPECT().GetAPIVersion().Return(0, nil).Once()
	// Expect two service browsers - one for _ship._tcp and one for _shippairing._tcp
	a.avahiMock.EXPECT().ServiceBrowserNew(
		mock.AnythingOfType("chan avahi.Service"),
		mock.AnythingOfType("chan avahi.Service"),
		int32(-1), int32(-1),
		shipZeroConfServiceType, shipZeroConfDomain,
		uint32(0)).Return(a.serviceBrowserMock, nil).Once()
	a.avahiMock.EXPECT().ServiceBrowserNew(
		mock.AnythingOfType("chan avahi.Service"),
		mock.AnythingOfType("chan avahi.Service"),
		int32(-1), int32(-1),
		shipPairingZeroConfServiceType, shipZeroConfDomain,
		uint32(0)).Return(a.serviceBrowserMock, nil).Once()
	success = a.sut.Start(api.PairingModeListener, false, nil)
	assert.True(a.T(), success)

	a.avahiMock.EXPECT().EntryGroupNew().Return(a.entryGroupMock, nil).Once()
	a.avahiMock.EXPECT().EntryGroupFree(a.entryGroupMock).Return().Once()
	a.entryGroupMock.EXPECT().AddService(mock.Anything, mock.Anything, mock.Anything, "dummytest", shipZeroConfServiceType, shipZeroConfDomain, "", mock.Anything, mock.Anything).Return(nil).Once()
	a.entryGroupMock.EXPECT().Commit().Return(nil).Once()
	instanceID, err := a.sut.AnnounceService(shipZeroConfServiceType, "dummytest", 4289, []string{"more=more"})
	assert.Nil(a.T(), err)
	assert.NotEmpty(a.T(), instanceID)

	a.sut.UnannounceService(instanceID)

	testService := avahi.Service{
		Interface: 0,
		Protocol:  0,
		Name:      "TestService",
		Type:      "_ship._tcp",
		Domain:    "local",
		Host:      "localhost",
		Aprotocol: -1,
		Flags:     0,
	}
	a.avahiMock.EXPECT().ResolveService(
		int32(1), testService.Protocol,
		testService.Name, testService.Type, testService.Domain,
		testService.Aprotocol, testService.Flags).Return(avahi.Service{}, nil).Once()
	err = a.sut.processService(testService, false, processMdnsEntry)
	assert.NotNil(a.T(), err)

	testService = avahi.Service{
		Interface: 1,
		Protocol:  0,
		Name:      "TestService",
		Type:      "_ship._tcp",
		Domain:    "local",
		Host:      "localhost",
		Flags:     0,
	}
	a.avahiMock.EXPECT().ResolveService(
		testService.Interface, testService.Protocol,
		mock.Anything, testService.Type, testService.Domain,
		testService.Aprotocol, testService.Flags).Return(avahi.Service{}, nil).Maybe()
	err = a.sut.processService(testService, false, processMdnsEntry)
	assert.NotNil(a.T(), err)

	err = a.sut.processService(testService, true, processMdnsEntry)
	assert.Nil(a.T(), err)

	err = a.sut.processAddedService(testService, processMdnsEntry)
	assert.NotNil(a.T(), err)
	err = a.sut.processRemovedService(testService, processMdnsEntry)
	assert.Nil(a.T(), err)

	testService.Address = "2001:db8::68"
	err = a.sut.processAddedService(testService, processMdnsEntry)
	assert.Nil(a.T(), err)

	testService.Address = "127.0.0.1"
	err = a.sut.processAddedService(testService, processMdnsEntry)
	assert.Nil(a.T(), err)

	testService = avahi.Service{
		Interface: 1,
		Protocol:  0,
		Name:      "TestService",
		Type:      "_ship._tcp",
		Domain:    "local",
		Aprotocol: -1,
		Flags:     0,
		Address:   "127.0.0.1",
		Txt:       [][]byte{[]byte("txtvers=1"), []byte("ski=133742247331")},
	}
	result := getServiceUniqueKey(testService)
	assert.Equal(a.T(), "TestService-_ship._tcp-local-0-1", result)
	a.avahiMock.EXPECT().ResolveService(
		testService.Interface, testService.Protocol,
		testService.Name, testService.Type, testService.Domain,
		testService.Aprotocol, testService.Flags).Return(avahi.Service{}, nil).Once()

	err = a.sut.processAddedService(testService, processMdnsEntry)
	assert.Nil(a.T(), err)
	assert.Equal(a.T(), "133742247331", a.sut.serviceElements["TestService-_ship._tcp-local-0-1"].elements["ski"])

	a.sut.ifaceIndexes = []int32{avahi.InterfaceUnspec}
	err = a.sut.processService(testService, false, processMdnsEntry)
	assert.NotNil(a.T(), err)

	a.avahiMock.EXPECT().Shutdown().Return().Once()
	// Two ServiceBrowserFree calls - one for each browser
	a.avahiMock.EXPECT().ServiceBrowserFree(a.serviceBrowserMock).Return().Times(2)
	a.sut.Shutdown()
}

// avahi does not keep TXT order, so a record not leading with txtvers is accepted
func (a *AvahiSuite) Test_processAddedService_TxtversOrder() {
	var cbCalled bool
	cb := func(elements map[string]string, name, host, service string, addresses []net.IP, port int, remove bool) {
		cbCalled = true
	}

	svc := avahi.Service{
		Interface: 1,
		Protocol:  0,
		Name:      "TestService",
		Type:      "_ship._tcp",
		Domain:    "local",
		Host:      "localhost",
		Address:   "127.0.0.1",
		Txt:       [][]byte{[]byte("ski=abc123"), []byte("txtvers=1")},
	}
	err := a.sut.processAddedService(svc, cb)
	assert.Nil(a.T(), err)
	assert.True(a.T(), cbCalled)
}

func (a *AvahiSuite) Test_Shutdown() {
	a.sut.Shutdown()
}

func (a *AvahiSuite) Test_ShutdownWaitsForInflightAnnounce() {
	t := a.T()
	a.avahiMock.EXPECT().Setup(mock.Anything).Return(nil).Once()
	a.avahiMock.EXPECT().Start().Return().Once()
	a.avahiMock.EXPECT().GetAPIVersion().Return(0, nil).Once()
	a.avahiMock.EXPECT().ServiceBrowserNew(
		mock.Anything, mock.Anything, int32(avahi.InterfaceUnspec), int32(avahi.ProtoUnspec),
		shipZeroConfServiceType, shipZeroConfDomain, uint32(0),
	).Return(a.serviceBrowserMock, nil).Once()
	a.Require().True(a.sut.Start(api.PairingModeOff, false, processMdnsEntry))

	commitEntered := make(chan struct{})
	commitReleased := make(chan struct{})
	commitFinished := make(chan struct{})
	releaseCommit := sync.OnceFunc(func() { close(commitReleased) })
	a.avahiMock.EXPECT().EntryGroupNew().Return(a.entryGroupMock, nil).Once()
	a.entryGroupMock.EXPECT().AddService(
		mock.Anything, mock.Anything, mock.Anything,
		"test", shipZeroConfServiceType, shipZeroConfDomain, "", mock.Anything, mock.Anything,
	).Return(nil).Once()
	a.entryGroupMock.EXPECT().Commit().Run(func() {
		close(commitEntered)
		<-commitReleased
		close(commitFinished)
	}).Return(nil).Once()
	a.avahiMock.EXPECT().ServiceBrowserFree(a.serviceBrowserMock).Return().Once()
	groupFreed := make(chan struct{})
	a.avahiMock.EXPECT().EntryGroupFree(a.entryGroupMock).Run(func(avahi.EntryGroupInterface) {
		select {
		case <-commitFinished:
		default:
			t.Error("Shutdown freed the entry group while Commit was blocked")
		}
		close(groupFreed)
	}).Return().Once()
	a.avahiMock.EXPECT().Shutdown().Run(func() {
		select {
		case <-groupFreed:
		default:
			t.Error("Avahi server shut down before the entry group was freed")
		}
	}).Return().Once()

	announceDone := make(chan struct{})
	var instanceID string
	var announceErr error
	go func() {
		defer close(announceDone)
		instanceID, announceErr = a.sut.AnnounceService(shipZeroConfServiceType, "test", 4729, nil)
	}()

	shutdownStarted := make(chan struct{})
	shutdownDone := make(chan struct{})
	startShutdown := sync.OnceFunc(func() {
		go func() {
			defer close(shutdownDone)
			close(shutdownStarted)
			a.sut.Shutdown()
		}()
	})
	t.Cleanup(func() {
		releaseCommit()
		startShutdown()
		select {
		case <-announceDone:
		case <-time.After(2 * time.Second):
			t.Error("announcement goroutine did not exit")
		}
		select {
		case <-shutdownDone:
		case <-time.After(2 * time.Second):
			t.Error("shutdown goroutine did not exit")
		}
	})

	select {
	case <-commitEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("announcement did not reach Commit")
	}

	// Start shutdown while Commit is blocked and give it a chance to tear
	// down the server if it no longer waits for the in-flight announcement.
	startShutdown()
	<-shutdownStarted
	select {
	case <-shutdownDone:
		t.Fatal("Shutdown returned before Commit was released")
	case <-time.After(100 * time.Millisecond):
	}

	releaseCommit()
	select {
	case <-announceDone:
		a.Require().NoError(announceErr)
		a.Require().NotEmpty(instanceID)
	case <-time.After(2 * time.Second):
		t.Fatal("announcement did not complete")
	}
	select {
	case <-shutdownDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Shutdown did not complete after Commit was released")
	}
}

func (a *AvahiSuite) Test_AnnounceDoesNotBlockUpdateInterfaces() {
	t := a.T()
	newGroupEntered := make(chan struct{})
	newGroupReleased := make(chan struct{})
	releaseNewGroup := sync.OnceFunc(func() { close(newGroupReleased) })
	a.avahiMock.EXPECT().EntryGroupNew().Run(func() {
		close(newGroupEntered)
		<-newGroupReleased
	}).Return(a.entryGroupMock, nil).Once()
	a.entryGroupMock.EXPECT().AddService(
		mock.Anything, mock.Anything, mock.Anything,
		"test", shipZeroConfServiceType, shipZeroConfDomain, "", mock.Anything, mock.Anything,
	).Return(nil).Once()
	a.entryGroupMock.EXPECT().Commit().Return(nil).Once()

	announceDone := make(chan struct{})
	var firstInstanceID string
	var announceErr error
	go func() {
		defer close(announceDone)
		firstInstanceID, announceErr = a.sut.AnnounceService(shipZeroConfServiceType, "test", 4729, nil)
	}()
	var updateDone chan struct{}
	t.Cleanup(func() {
		releaseNewGroup()
		select {
		case <-announceDone:
		case <-time.After(2 * time.Second):
			t.Error("announcement goroutine did not exit")
		}
		if updateDone != nil {
			select {
			case <-updateDone:
			case <-time.After(2 * time.Second):
				t.Error("interface update goroutine did not exit")
			}
		}
	})

	select {
	case <-newGroupEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("announcement did not reach EntryGroupNew")
	}
	updateDone = make(chan struct{})
	go func() {
		defer close(updateDone)
		a.sut.UpdateInterfaces(nil, []int32{2})
	}()
	select {
	case <-updateDone:
	case <-time.After(2 * time.Second):
		t.Fatal("UpdateInterfaces blocked while EntryGroupNew was in flight")
	}

	releaseNewGroup()
	select {
	case <-announceDone:
		a.Require().NoError(announceErr)
		a.Require().NotEmpty(firstInstanceID)
	case <-time.After(2 * time.Second):
		t.Fatal("announcement did not complete")
	}

	// A subsequent announcement must use the new interface regardless of
	// when the in-flight announcement read the interface list.
	nextGroup := mocks.NewEntryGroupInterface(t)
	expectAvahiTTLRecords(nextGroup)
	a.avahiMock.EXPECT().EntryGroupNew().Return(nextGroup, nil).Once()
	nextGroup.EXPECT().AddService(
		int32(2), mock.Anything, mock.Anything,
		"updated", shipZeroConfServiceType, shipZeroConfDomain, "", mock.Anything, mock.Anything,
	).Return(nil).Once()
	nextGroup.EXPECT().Commit().Return(nil).Once()
	_, err := a.sut.AnnounceService(shipZeroConfServiceType, "updated", 4729, nil)
	a.Require().NoError(err)
}

func (a *AvahiSuite) Test_Announce() {
	someError := errors.New("some error")
	a.sut.avServer = a.avahiMock

	a.avahiMock.EXPECT().EntryGroupNew().Return(nil, someError).Once()
	_, err := a.sut.AnnounceService(shipZeroConfServiceType, "dummytest", 4289, []string{"more=more"})
	assert.NotNil(a.T(), err)

	a.avahiMock.EXPECT().EntryGroupNew().Return(a.entryGroupMock, nil).Once()
	a.entryGroupMock.EXPECT().AddService(mock.Anything, mock.Anything, mock.Anything, "dummytest", shipZeroConfServiceType, shipZeroConfDomain, "", mock.Anything, mock.Anything).Return(someError).Once()
	a.avahiMock.EXPECT().EntryGroupFree(a.entryGroupMock).Return().Once() // Cleanup after AddService failure
	_, err = a.sut.AnnounceService(shipZeroConfServiceType, "dummytest", 4289, []string{"more=more"})
	assert.NotNil(a.T(), err)

	a.avahiMock.EXPECT().EntryGroupNew().Return(a.entryGroupMock, nil).Once()
	a.entryGroupMock.EXPECT().AddService(mock.Anything, mock.Anything, mock.Anything, "dummytest", shipZeroConfServiceType, shipZeroConfDomain, "", mock.Anything, mock.Anything).Return(nil).Once()
	a.entryGroupMock.EXPECT().Commit().Return(someError).Once()
	a.avahiMock.EXPECT().EntryGroupFree(a.entryGroupMock).Return().Once() // Cleanup after Commit failure
	_, err = a.sut.AnnounceService(shipZeroConfServiceType, "dummytest", 4289, []string{"more=more"})
	assert.NotNil(a.T(), err)

	a.entryGroupMock.EXPECT().AddService(mock.Anything, mock.Anything, mock.Anything, "dummytest", shipZeroConfServiceType, shipZeroConfDomain, "", mock.Anything, mock.Anything).Return(nil).Once()
	a.entryGroupMock.EXPECT().Commit().Return(nil).Once()
	a.avahiMock.EXPECT().EntryGroupNew().Return(a.entryGroupMock, nil).Once()
	instanceID2, err := a.sut.AnnounceService(shipZeroConfServiceType, "dummytest", 4289, []string{"more=more"})
	assert.Nil(a.T(), err)
	assert.NotEmpty(a.T(), instanceID2)

	a.avahiMock.EXPECT().EntryGroupFree(a.entryGroupMock).Return().Once()
	a.sut.UnannounceService(instanceID2)

	// Test calling UnannounceService on non-existent service
	a.sut.UnannounceService("nonexistent")
}

func (a *AvahiSuite) Test_Announce_Pairing() {
	someError := errors.New("some error")
	a.sut.avServer = a.avahiMock

	a.avahiMock.EXPECT().EntryGroupNew().Return(nil, someError).Once()
	_, err := a.sut.AnnounceService(shipPairingZeroConfServiceType, "dummytest", 4289, []string{"more=more"})
	assert.NotNil(a.T(), err)

	a.avahiMock.EXPECT().EntryGroupNew().Return(a.entryGroupMock, nil).Once()
	a.entryGroupMock.EXPECT().AddService(mock.Anything, mock.Anything, mock.Anything, "dummytest", shipPairingZeroConfServiceType, shipZeroConfDomain, "", mock.Anything, mock.Anything).Return(someError).Once()
	a.avahiMock.EXPECT().EntryGroupFree(a.entryGroupMock).Return().Once() // Cleanup after AddService failure
	_, err = a.sut.AnnounceService(shipPairingZeroConfServiceType, "dummytest", 4289, []string{"more=more"})
	assert.NotNil(a.T(), err)

	a.avahiMock.EXPECT().EntryGroupNew().Return(a.entryGroupMock, nil).Once()
	a.entryGroupMock.EXPECT().AddService(mock.Anything, mock.Anything, mock.Anything, "dummytest", shipPairingZeroConfServiceType, shipZeroConfDomain, "", mock.Anything, mock.Anything).Return(nil).Once()
	a.entryGroupMock.EXPECT().Commit().Return(someError).Once()
	a.avahiMock.EXPECT().EntryGroupFree(a.entryGroupMock).Return().Once() // Cleanup after Commit failure
	_, err = a.sut.AnnounceService(shipPairingZeroConfServiceType, "dummytest", 4289, []string{"more=more"})
	assert.NotNil(a.T(), err)

	a.entryGroupMock.EXPECT().AddService(mock.Anything, mock.Anything, mock.Anything, "dummytest", shipPairingZeroConfServiceType, shipZeroConfDomain, "", mock.Anything, mock.Anything).Return(nil).Once()
	a.entryGroupMock.EXPECT().Commit().Return(nil).Once()
	a.avahiMock.EXPECT().EntryGroupNew().Return(a.entryGroupMock, nil).Once()
	pairingInstanceID, err := a.sut.AnnounceService(shipPairingZeroConfServiceType, "dummytest", 4289, []string{"more=more"})
	assert.Nil(a.T(), err)
	assert.NotEmpty(a.T(), pairingInstanceID)

	a.avahiMock.EXPECT().EntryGroupFree(a.entryGroupMock).Return().Once()
	a.sut.UnannounceService(pairingInstanceID)

	// Test calling UnannounceService on non-existent service
	a.sut.UnannounceService("nonexistent")
}

func (a *AvahiSuite) Test_ReconnectWhileAnnouncementsChange() {
	const serviceCount = 32
	// Keep both workers schedulable even when the test runner defaults to one P.
	if runtime.GOMAXPROCS(0) < 2 {
		previous := runtime.GOMAXPROCS(2)
		defer runtime.GOMAXPROCS(previous)
	}
	provider := a.sut
	a.avahiMock.EXPECT().Setup(mock.Anything).Return(nil).Times(2)
	a.avahiMock.EXPECT().Start().Return().Times(2)
	a.avahiMock.EXPECT().GetAPIVersion().Return(0, nil).Times(2)
	a.avahiMock.EXPECT().ServiceBrowserNew(
		mock.Anything, mock.Anything, int32(avahi.InterfaceUnspec), int32(avahi.ProtoUnspec),
		shipZeroConfServiceType, shipZeroConfDomain, uint32(0),
	).Return(a.serviceBrowserMock, nil).Times(2)
	a.avahiMock.EXPECT().ServiceBrowserFree(a.serviceBrowserMock).Return().Once()
	a.avahiMock.EXPECT().Shutdown().Return().Once()
	a.avahiMock.EXPECT().EntryGroupNew().Return(a.entryGroupMock, nil)
	a.entryGroupMock.EXPECT().AddService(
		mock.Anything, mock.Anything, mock.Anything,
		"restored", shipPairingZeroConfServiceType, shipZeroConfDomain, "", mock.Anything, mock.Anything,
	).Return(nil).Times(2 * serviceCount)
	a.entryGroupMock.EXPECT().AddService(
		mock.Anything, mock.Anything, mock.Anything,
		"temporary", shipPairingZeroConfServiceType, shipZeroConfDomain, "", mock.Anything, mock.Anything,
	).Return(nil).Times(serviceCount)
	a.entryGroupMock.EXPECT().Commit().Return(nil)

	// Start publishing and removing services once reconnect frees the first
	// stale entry group, while the remaining groups still need restoring.
	var startWrites sync.Once
	writerReady := make(chan struct{})
	writesDone := make(chan error, 1)
	a.avahiMock.EXPECT().EntryGroupFree(a.entryGroupMock).Run(func(avahi.EntryGroupInterface) {
		startWrites.Do(func() {
			go func() {
				defer close(writesDone)
				close(writerReady)
				for range serviceCount {
					instanceID, err := provider.AnnounceService(shipPairingZeroConfServiceType, "temporary", 4729, nil)
					if err == nil {
						err = provider.UnannounceService(instanceID)
					}
					if err != nil {
						writesDone <- err
						return
					}
				}
			}()
			<-writerReady
		})
	}).Return()

	a.Require().True(provider.Start(api.PairingModeOff, true, processMdnsEntry))
	defer provider.Shutdown()
	defer startWrites.Do(func() {}) // Cleanup must not start the writer if reconnect never did.
	for range serviceCount {
		_, err := provider.AnnounceService(shipPairingZeroConfServiceType, "restored", 4729, nil)
		a.Require().NoError(err)
	}

	provider.attemptReconnect(processMdnsEntry)
	select {
	case err := <-writesDone:
		a.Require().NoError(err)
	case <-time.After(2 * time.Second):
		a.T().Fatal("concurrent announcement changes did not complete")
	}
}

func (a *AvahiSuite) Test_Avahi_Reconnect() {
	// As we do not have an Avahi server running for automated testing
	// these tests are very limited
	cb := func(elements map[string]string, name, host, service string, addresses []net.IP, port int, remove bool) {
		assert.NotEqual(a.T(), "", name)
	}

	a.avahiMock.EXPECT().Setup(mock.Anything).Return(nil).Once()
	a.avahiMock.EXPECT().Start().Return().Once()
	a.avahiMock.EXPECT().GetAPIVersion().Return(0, nil).Once()
	// Expect two service browsers - one for _ship._tcp and one for _shippairing._tcp
	a.avahiMock.EXPECT().ServiceBrowserNew(
		mock.AnythingOfType("chan avahi.Service"),
		mock.AnythingOfType("chan avahi.Service"),
		int32(-1), int32(-1),
		shipZeroConfServiceType, shipZeroConfDomain,
		uint32(0)).Return(a.serviceBrowserMock, nil).Once()
	a.avahiMock.EXPECT().ServiceBrowserNew(
		mock.AnythingOfType("chan avahi.Service"),
		mock.AnythingOfType("chan avahi.Service"),
		int32(-1), int32(-1),
		shipPairingZeroConfServiceType, shipZeroConfDomain,
		uint32(0)).Return(a.serviceBrowserMock, nil).Once()
	available := a.sut.Start(api.PairingModeListener, true, cb)
	assert.True(a.T(), available)

	a.avahiMock.EXPECT().EntryGroupNew().Return(a.entryGroupMock, nil).Once()
	a.entryGroupMock.EXPECT().AddService(mock.Anything, mock.Anything, mock.Anything, "dummytest", shipZeroConfServiceType, shipZeroConfDomain, "", mock.Anything, mock.Anything).Return(nil).Once()
	a.entryGroupMock.EXPECT().Commit().Return(nil).Once()
	_, err := a.sut.AnnounceService(shipZeroConfServiceType, "dummytest", 4289, []string{"more=more"})
	assert.Nil(a.T(), err)

	// a.avahiMock.EXPECT().Shutdown().Return().Once()
	// a.sut.avServer.Shutdown()
	a.avahiMock.EXPECT().Setup(mock.Anything).Return(nil).Once()
	a.avahiMock.EXPECT().Start().Return().Once()
	a.avahiMock.EXPECT().GetAPIVersion().Return(0, nil).Once()
	// Expect two service browsers on reconnect
	a.avahiMock.EXPECT().ServiceBrowserNew(
		mock.AnythingOfType("chan avahi.Service"),
		mock.AnythingOfType("chan avahi.Service"),
		int32(-1), int32(-1),
		shipZeroConfServiceType, shipZeroConfDomain,
		uint32(0)).Return(a.serviceBrowserMock, nil).Once()
	a.avahiMock.EXPECT().ServiceBrowserNew(
		mock.AnythingOfType("chan avahi.Service"),
		mock.AnythingOfType("chan avahi.Service"),
		int32(-1), int32(-1),
		shipPairingZeroConfServiceType, shipZeroConfDomain,
		uint32(0)).Return(a.serviceBrowserMock, nil).Once()
	a.avahiMock.EXPECT().EntryGroupNew().Return(a.entryGroupMock, nil).Once()
	a.entryGroupMock.EXPECT().AddService(mock.Anything, mock.Anything, mock.Anything, "dummytest", shipZeroConfServiceType, shipZeroConfDomain, "", mock.Anything, mock.Anything).Return(nil).Once()
	a.entryGroupMock.EXPECT().Commit().Return(nil).Once()
	// Announce now frees the old entry group after committing the new one (create-then-swap)
	a.avahiMock.EXPECT().EntryGroupFree(a.entryGroupMock).Return().Once()
	a.sut.avahiCallback(avahi.Disconnected)

	// wait, as the cb will be invoked async
	time.Sleep(time.Second * 2)

	a.sut.mux.Lock()
	assert.NotNil(a.T(), a.sut.avServer)
	a.sut.mux.Unlock()

	a.avahiMock.EXPECT().EntryGroupFree(a.entryGroupMock).Return().Once()
	a.avahiMock.EXPECT().Shutdown().Return().Once()
	// Two ServiceBrowserFree calls - one for each browser
	a.avahiMock.EXPECT().ServiceBrowserFree(a.serviceBrowserMock).Return().Times(2)
	a.sut.Shutdown()

	a.avahiMock.EXPECT().Setup(mock.Anything).Return(nil).Once()
	a.avahiMock.EXPECT().Start().Return().Once()
	a.avahiMock.EXPECT().GetAPIVersion().Return(0, nil).Once()
	// Expect two service browsers after shutdown and restart
	a.avahiMock.EXPECT().ServiceBrowserNew(
		mock.AnythingOfType("chan avahi.Service"),
		mock.AnythingOfType("chan avahi.Service"),
		int32(-1), int32(-1),
		shipZeroConfServiceType, shipZeroConfDomain,
		uint32(0)).Return(a.serviceBrowserMock, nil).Once()
	a.avahiMock.EXPECT().ServiceBrowserNew(
		mock.AnythingOfType("chan avahi.Service"),
		mock.AnythingOfType("chan avahi.Service"),
		int32(-1), int32(-1),
		shipPairingZeroConfServiceType, shipZeroConfDomain,
		uint32(0)).Return(a.serviceBrowserMock, nil).Once()
	available = a.sut.Start(api.PairingModeListener, true, cb)
	assert.True(a.T(), available)
	a.sut.mux.Lock()
	assert.NotNil(a.T(), a.sut.avServer)
	a.sut.mux.Unlock()

	a.avahiMock.EXPECT().Shutdown().Return().Once()
	// Two ServiceBrowserFree calls - one for each browser
	a.avahiMock.EXPECT().ServiceBrowserFree(a.serviceBrowserMock).Return().Times(2)
	a.sut.Shutdown()

	a.avahiMock.EXPECT().Shutdown().Return().Once()
	a.sut.Shutdown()
}

func (a *AvahiSuite) Test_chanListener() {
	// As we do not have an Avahi server running for automated testing
	// these tests are very limited
	cb := func(elements map[string]string, name, host, service string, addresses []net.IP, port int, remove bool) {
		assert.NotEqual(a.T(), "", name)
	}

	a.avahiMock.EXPECT().Setup(mock.Anything).Return(nil).Once()
	a.avahiMock.EXPECT().Start().Return().Once()
	a.avahiMock.EXPECT().GetAPIVersion().Return(0, nil).Once()
	// Expect two service browsers - one for _ship._tcp and one for _shippairing._tcp
	a.avahiMock.EXPECT().ServiceBrowserNew(
		mock.AnythingOfType("chan avahi.Service"),
		mock.AnythingOfType("chan avahi.Service"),
		int32(-1), int32(-1),
		shipZeroConfServiceType, shipZeroConfDomain,
		uint32(0)).Return(a.serviceBrowserMock, nil).Once()
	a.avahiMock.EXPECT().ServiceBrowserNew(
		mock.AnythingOfType("chan avahi.Service"),
		mock.AnythingOfType("chan avahi.Service"),
		int32(-1), int32(-1),
		shipPairingZeroConfServiceType, shipZeroConfDomain,
		uint32(0)).Return(a.serviceBrowserMock, nil).Once()
	// instance of a previous browser, e.g. before an avahi reconnect
	a.sut.serviceElements["Stale-_ship._tcp-local-0-1"] = avahiServiceInstance{}
	available := a.sut.Start(api.PairingModeListener, true, cb)
	assert.True(a.T(), available)
	a.sut.muxEl.RLock()
	assert.Equal(a.T(), 0, len(a.sut.serviceElements))
	a.sut.muxEl.RUnlock()

	time.Sleep(time.Second * 1)

	testService := avahi.Service{
		Interface: 1,
		Protocol:  0,
		Name:      "TestService",
		Type:      "_ship._tcp",
		Domain:    "local",
		Host:      "localhost",
		Aprotocol: -1,
		Flags:     0,
		Address:   "127.0.0.1",
	}
	a.avahiMock.EXPECT().ResolveService(
		testService.Interface, testService.Protocol,
		testService.Name, testService.Type, testService.Domain,
		testService.Aprotocol, testService.Flags).Return(testService, nil).Once()
	a.sut.addServiceChan <- testService
	time.Sleep(time.Second * 1)
	a.sut.muxEl.Lock()
	assert.Equal(a.T(), 1, len(a.sut.serviceElements))
	a.sut.muxEl.Unlock()

	a.sut.removeServiceChan <- testService
	time.Sleep(time.Second * 1)

	a.avahiMock.EXPECT().Shutdown().Return().Once()
	// Two ServiceBrowserFree calls - one for each browser
	a.avahiMock.EXPECT().ServiceBrowserFree(a.serviceBrowserMock).Return().Times(2)
	a.sut.Shutdown()
}

func (a *AvahiSuite) Test_Avahi_ShutdownDuringReconnect() {
	someError := errors.New("some error")

	// avahi stays down; a reconnect attempt must not undo the shutdown
	a.avahiMock.EXPECT().Setup(mock.Anything).Return(someError).Maybe()
	a.avahiMock.EXPECT().Shutdown().Return().Once()

	a.sut.setupSuccessful = true
	a.sut.reconnectInProgress = true
	go a.sut.attemptReconnect(nil)

	// shut down while the reconnect goroutine sleeps before its first attempt
	time.Sleep(100 * time.Millisecond)
	done := make(chan struct{})
	go func() {
		a.sut.Shutdown()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		a.T().Fatal("Shutdown must return once the reconnect goroutine wakes up")
	}

	a.sut.mux.Lock()
	assert.True(a.T(), a.sut.manualShutdown)
	a.sut.mux.Unlock()
}

func (a *AvahiSuite) Test_SetAutoAcceptUpdatesTxtInPlace() {
	a.avahiMock.EXPECT().EntryGroupNew().Return(a.entryGroupMock, nil).Once()
	a.entryGroupMock.EXPECT().AddService(mock.Anything, mock.Anything, mock.Anything, "serviceName", shipZeroConfServiceType, shipZeroConfDomain, "", mock.Anything, mock.Anything).Return(nil).Once()
	a.entryGroupMock.EXPECT().Commit().Return(nil).Once()

	mgr := NewMDNS("test", "brand", "model", "EnergyManagementSystem", "12345", nil, "shipid", "serviceName", 4729, nil, MdnsProviderSelectionAll)
	mgr.mdnsProvider = a.sut
	assert.Nil(a.T(), mgr.AnnounceMdnsEntry())

	mgr.SetAutoAccept(true)
	assert.True(a.T(), mgr.isServiceAnnounced())
	assert.Contains(a.T(), a.sut.instanceStates[mgr.announcedInstanceID()].Txt, "register=true")

	// avahi rejects a second entry with the same name, the TXT record must change in place
	a.entryGroupMock.AssertCalled(a.T(), "AddRecord", int32(1), int32(avahi.ProtoUnspec), uint32(avahi.PublishUnique|avahi.PublishUpdate),
		"serviceName._ship._tcp.local", uint16(dnsClassIN), uint16(dnsTypeTXT), uint32(avahiRecordTTL),
		mock.MatchedBy(func(rdata []byte) bool { return bytes.Contains(rdata, []byte("\x0dregister=true")) }))
}

// expectAvahiTTLRecords accepts the AddRecord calls that set the 120 s TTL after AddService
func expectAvahiTTLRecords(eg *mocks.EntryGroupInterface) {
	eg.EXPECT().AddRecord(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, uint32(avahiRecordTTL), mock.Anything).Return(nil).Maybe()
}

func TestSetAvahiServiceTTL(t *testing.T) {
	eg := mocks.NewEntryGroupInterface(t)
	typeWire := []byte("\x0c_shippairing\x04_tcp\x05local\x00")

	eg.EXPECT().AddRecord(int32(2), int32(avahi.ProtoUnspec), uint32(avahi.PublishUpdate), "_shippairing._tcp.local",
		uint16(dnsClassIN), uint16(dnsTypePTR), uint32(120), append([]byte("\x05a.b c"), typeWire...)).Return(nil).Once()
	eg.EXPECT().AddRecord(int32(2), int32(avahi.ProtoUnspec), uint32(avahi.PublishUpdate), "_services._dns-sd._udp.local",
		uint16(dnsClassIN), uint16(dnsTypePTR), uint32(120), typeWire).Return(nil).Once()
	eg.EXPECT().AddRecord(int32(2), int32(avahi.ProtoUnspec), uint32(avahi.PublishUnique|avahi.PublishUpdate), "a\\.b\\032c._shippairing._tcp.local",
		uint16(dnsClassIN), uint16(dnsTypeTXT), uint32(120), []byte("\x03x=1\x00")).Return(nil).Once()

	assert.NoError(t, setAvahiServiceTTL(eg, 2, "a.b c", shipPairingZeroConfServiceType, [][]byte{[]byte("x=1"), {}}))
}

// avahi reports a service instance per interface and protocol, removing one
// instance must not report the service as removed while others still exist
func (a *AvahiSuite) Test_RemoveServiceInstancePerInterface() {
	removes := 0
	cb := func(elements map[string]string, name, host, service string, addresses []net.IP, port int, remove bool) {
		if remove {
			removes++
		}
	}

	instance := func(iface, protocol int32) avahi.Service {
		return avahi.Service{
			Interface: iface,
			Protocol:  protocol,
			Name:      "TestService",
			Type:      "_ship._tcp",
			Domain:    "local",
			Host:      "localhost.local",
			Address:   "192.168.1.1",
			Port:      4711,
			Txt:       [][]byte{[]byte("txtvers=1"), []byte("ski=1234")},
		}
	}
	ipv4If1 := instance(1, avahi.ProtoInet)
	ipv6If1 := instance(1, avahi.ProtoInet6)
	ipv4If2 := instance(2, avahi.ProtoInet)
	// shares the name prefix, must not keep "TestService" alive
	otherService := instance(1, avahi.ProtoInet)
	otherService.Name = "TestService2"

	for _, service := range []avahi.Service{ipv4If1, ipv6If1, ipv4If2, otherService} {
		assert.Nil(a.T(), a.sut.processAddedService(service, cb))
	}

	assert.Nil(a.T(), a.sut.processRemovedService(ipv4If1, cb))
	assert.Equal(a.T(), 0, removes)

	assert.Nil(a.T(), a.sut.processRemovedService(ipv6If1, cb))
	assert.Equal(a.T(), 0, removes)

	// remove of an instance that was never added, e.g. because its resolve failed
	assert.Nil(a.T(), a.sut.processRemovedService(instance(3, avahi.ProtoInet), cb))
	assert.Equal(a.T(), 0, removes)

	assert.Nil(a.T(), a.sut.processRemovedService(ipv4If2, cb))
	assert.Equal(a.T(), 1, removes)

	assert.Nil(a.T(), a.sut.processRemovedService(otherService, cb))
	assert.Equal(a.T(), 2, removes)

	a.sut.muxEl.RLock()
	assert.Equal(a.T(), 0, len(a.sut.serviceElements))
	a.sut.muxEl.RUnlock()
}

// reconnectHookLogger runs hook on the first failed re-announce, which is logged outside a.mux
type reconnectHookLogger struct {
	logging.NoLogging
	once sync.Once
	hook func()
}

func (l *reconnectHookLogger) Debugf(format string, args ...interface{}) {
	if strings.Contains(format, "re-announcing") {
		l.once.Do(l.hook)
	}
}

func (a *AvahiSuite) Test_Avahi_ReconnectKeepsInstanceIDs() {
	someError := errors.New("some error")
	newEntryGroupMock := mocks.NewEntryGroupInterface(a.T())
	expectAvahiTTLRecords(newEntryGroupMock)

	a.avahiMock.EXPECT().EntryGroupNew().Return(a.entryGroupMock, nil).Times(3)
	a.entryGroupMock.EXPECT().AddService(mock.Anything, mock.Anything, mock.Anything, mock.Anything, shipZeroConfServiceType, shipZeroConfDomain, "", mock.Anything, mock.Anything).Return(nil).Times(3)
	a.entryGroupMock.EXPECT().Commit().Return(nil).Times(3)
	ids := make(map[string]string)
	for _, name := range []string{"first", "second", "third"} {
		instanceID, err := a.sut.AnnounceService(shipZeroConfServiceType, name, 4289, []string{"more=more"})
		assert.Nil(a.T(), err)
		ids[name] = instanceID
	}

	a.avahiMock.EXPECT().Setup(mock.Anything).Return(nil).Once()
	a.avahiMock.EXPECT().Start().Return().Once()
	a.avahiMock.EXPECT().GetAPIVersion().Return(0, nil).Once()
	a.avahiMock.EXPECT().ServiceBrowserNew(
		mock.AnythingOfType("chan avahi.Service"),
		mock.AnythingOfType("chan avahi.Service"),
		int32(-1), int32(-1),
		shipZeroConfServiceType, shipZeroConfDomain,
		uint32(0)).Return(a.serviceBrowserMock, nil).Once()
	a.avahiMock.EXPECT().EntryGroupNew().Return(newEntryGroupMock, nil)
	a.avahiMock.EXPECT().EntryGroupFree(mock.Anything).Return().Maybe()

	// the first re-announce fails, then one of the others is unannounced before it is re-announced
	var failed, unannounced, kept string
	newEntryGroupMock.EXPECT().AddService(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, shipZeroConfDomain, "", mock.Anything, mock.Anything).
		Run(func(_ int32, _ int32, _ uint32, name string, _ string, _ string, _ string, _ uint16, _ [][]byte) {
			if failed == "" {
				failed = ids[name]
			}
		}).Return(nil)
	newEntryGroupMock.EXPECT().Commit().Return(someError).Once()
	newEntryGroupMock.EXPECT().Commit().Return(nil).Maybe()

	logging.SetLogging(&reconnectHookLogger{hook: func() {
		for _, instanceID := range ids {
			switch {
			case instanceID == failed:
			case unannounced == "":
				unannounced = instanceID
			default:
				kept = instanceID
			}
		}
		assert.Nil(a.T(), a.sut.UnannounceService(unannounced))
	}})
	defer logging.SetLogging(&logging.NoLogging{})

	a.sut.attemptReconnect(nil)

	a.sut.mux.Lock()
	assert.ElementsMatch(a.T(), []string{failed, kept}, slices.Collect(maps.Keys(a.sut.serviceInstances)))
	assert.ElementsMatch(a.T(), []string{failed, kept}, slices.Collect(maps.Keys(a.sut.instanceEntryGroups)))
	a.sut.mux.Unlock()

	// the instance IDs handed out before the reconnect must still withdraw the announcements
	assert.Nil(a.T(), a.sut.UnannounceService(kept))
	assert.Nil(a.T(), a.sut.UnannounceService(failed))
}

func (a *AvahiSuite) Test_Avahi_ReconnectSkipsUnannouncedShipService() {
	a.avahiMock.EXPECT().EntryGroupNew().Return(a.entryGroupMock, nil).Once()
	a.entryGroupMock.EXPECT().AddService(mock.Anything, mock.Anything, mock.Anything, mock.Anything, shipZeroConfServiceType, shipZeroConfDomain, "", mock.Anything, mock.Anything).Return(nil).Once()
	a.entryGroupMock.EXPECT().Commit().Return(nil).Once()
	a.avahiMock.EXPECT().EntryGroupFree(a.entryGroupMock).Return().Once()

	instanceID, err := a.sut.AnnounceService(shipZeroConfServiceType, "test", 4289, []string{"more=more"})
	assert.Nil(a.T(), err)
	assert.Nil(a.T(), a.sut.UnannounceService(instanceID))

	a.avahiMock.EXPECT().Setup(mock.Anything).Return(nil).Once()
	a.avahiMock.EXPECT().Start().Return().Once()
	a.avahiMock.EXPECT().GetAPIVersion().Return(0, nil).Once()
	a.avahiMock.EXPECT().ServiceBrowserNew(
		mock.AnythingOfType("chan avahi.Service"),
		mock.AnythingOfType("chan avahi.Service"),
		int32(-1), int32(-1),
		shipZeroConfServiceType, shipZeroConfDomain,
		uint32(0)).Return(a.serviceBrowserMock, nil).Once()

	// a withdrawn service must not come back after a reconnect
	a.sut.autoReconnect = true
	a.sut.avahiCallback(avahi.Disconnected)
	assert.Eventually(a.T(), func() bool {
		a.sut.reconnectMux.Lock()
		defer a.sut.reconnectMux.Unlock()
		return !a.sut.reconnectInProgress
	}, 5*time.Second, 50*time.Millisecond)
}

func (a *AvahiSuite) Test_RemovingAvahiInstanceWithdrawsItsAddress() {
	manager, entries := a.discoverySnapshot()
	a.sut.UpdateInterfaces(nil, []int32{1, 2})
	first := avahiShipInstance("Meter", "1234", "192.0.2.1", 1)
	second := avahiShipInstance("Meter", "1234", "192.0.2.2", 2)
	a.discoverAvahiInstance(manager, first)
	a.discoverAvahiInstance(manager, second)

	before := entries()
	a.Require().Contains(before, "Meter")
	firstIP, secondIP := net.ParseIP(first.Address), net.ParseIP(second.Address)
	a.Require().ElementsMatch([]net.IP{firstIP, secondIP}, before["Meter"].Addresses)

	a.Require().NoError(a.sut.processService(avahiBrowseEvent(first), true, manager.processMdnsEntry))

	after := entries()
	a.Require().Contains(after, "Meter", "the peer is still available on interface 2")
	a.Equal([]net.IP{secondIP}, after["Meter"].Addresses, "interface 1's address should be withdrawn")
}

func (a *AvahiSuite) Test_RemovingLastAvahiInstanceAfterInterfaceIsDroppedEvictsPeer() {
	manager, entries := a.discoverySnapshot()
	a.sut.UpdateInterfaces(nil, []int32{1, 2})
	first := avahiShipInstance("Meter", "1234", "192.0.2.1", 1)
	second := avahiShipInstance("Meter", "1234", "192.0.2.1", 2)
	a.discoverAvahiInstance(manager, first)
	a.discoverAvahiInstance(manager, second)
	a.Require().Contains(entries(), "Meter")

	a.sut.UpdateInterfaces(nil, []int32{2})
	// The refresh may already have retired interface 1's instance.
	_ = a.sut.processService(avahiBrowseEvent(first), true, manager.processMdnsEntry)
	a.Require().Contains(entries(), "Meter", "interface 2 still advertises the peer")
	a.Require().NoError(a.sut.processService(avahiBrowseEvent(second), true, manager.processMdnsEntry))

	a.NotContains(entries(), "Meter", "a dropped interface must not keep a departed peer discoverable")
}

func avahiShipInstance(name, ski, address string, iface int32) avahi.Service {
	return avahi.Service{
		Interface: iface,
		Protocol:  avahi.ProtoInet,
		Name:      name,
		Type:      shipZeroConfServiceType,
		Domain:    "local",
		Host:      "meter.local",
		Address:   address,
		Port:      4711,
		Txt:       [][]byte{[]byte("txtvers=1"), []byte("id=" + name), []byte("path=/ship"), []byte("ski=" + ski), []byte("register=false")},
	}
}

func avahiBrowseEvent(instance avahi.Service) avahi.Service {
	return avahi.Service{
		Interface: instance.Interface,
		Protocol:  instance.Protocol,
		Name:      instance.Name,
		Type:      instance.Type,
		Domain:    instance.Domain,
	}
}

func (a *AvahiSuite) discoverAvahiInstance(manager *MdnsManager, instance avahi.Service) {
	a.T().Helper()
	a.avahiMock.EXPECT().ResolveService(
		instance.Interface, instance.Protocol, instance.Name, instance.Type, instance.Domain, int32(avahi.ProtoUnspec), uint32(0),
	).Return(instance, nil).Once()
	a.Require().NoError(a.sut.processService(avahiBrowseEvent(instance), false, manager.processMdnsEntry))
}

type avahiDiscoverySnapshots chan map[string]*api.MdnsEntry

func (snapshots avahiDiscoverySnapshots) ReportMdnsEntries(entries map[string]*api.MdnsEntry, newEntries bool) {
	if !newEntries {
		snapshots <- entries
	}
}

func (a *AvahiSuite) discoverySnapshot() (*MdnsManager, func() map[string]*api.MdnsEntry) {
	manager := NewMDNS("", "", "", "", "", nil, "", "", 0, nil, MdnsProviderSelectionTestSetup)
	snapshots := make(avahiDiscoverySnapshots, 1)
	manager.setReportInterface(snapshots)
	return manager, func() map[string]*api.MdnsEntry {
		a.T().Helper()
		manager.RequestMdnsEntries()
		select {
		case entries := <-snapshots:
			return entries
		case <-time.After(time.Second):
			a.T().Fatal("timed out waiting for requested mDNS entries")
			return nil
		}
	}
}

// the pairing handler removes its entry on any remove, so an instance that
// leaves while another one still advertises the service must not be reported
func (a *AvahiSuite) Test_RemovingAvahiPairingInstanceKeepsServiceUntilLastIsGone() {
	a.sut.UpdateInterfaces(nil, []int32{1, 2})
	first := avahiShipInstance("Pair", "1234", "192.0.2.1", 1)
	second := avahiShipInstance("Pair", "1234", "192.0.2.2", 2)
	first.Type, second.Type = shipPairingZeroConfServiceType, shipPairingZeroConfServiceType

	var removes [][]net.IP
	cb := func(elements map[string]string, name, host, service string, addresses []net.IP, port int, remove bool) {
		if remove {
			removes = append(removes, addresses)
		}
	}
	for _, instance := range []avahi.Service{first, second} {
		a.avahiMock.EXPECT().ResolveService(
			instance.Interface, instance.Protocol, instance.Name, instance.Type, instance.Domain, int32(avahi.ProtoUnspec), uint32(0),
		).Return(instance, nil).Once()
		a.Require().NoError(a.sut.processService(avahiBrowseEvent(instance), false, cb))
	}

	a.Require().NoError(a.sut.processService(avahiBrowseEvent(first), true, cb))
	a.Empty(removes, "interface 2 still advertises the pairing service")

	a.Require().NoError(a.sut.processService(avahiBrowseEvent(second), true, cb))
	a.Equal([][]net.IP{nil}, removes)
}
