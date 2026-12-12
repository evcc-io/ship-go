package ship

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/evcc-io/ship-go/mocks"
	"github.com/evcc-io/ship-go/model"
	"github.com/stretchr/testify/mock"
)

// eebus json as peers send it, with and without the message type byte stripped
var fuzzSeeds = []string{
	`{"connectionHello":[{"phase":"ready"},{"waiting":60000}]}`,
	`{"connectionHello":[{"phase":"pending"},{"prolongationRequest":true}]}`,
	`{"messageProtocolHandshake":[{"handshakeType":"announceMax"},{"version":[{"major":1},{"minor":0}]},{"formats":[{"format":["JSON-UTF8"]}]}]}`,
	`{"messageProtocolHandshakeError":[{"error":2}]}`,
	`{"connectionPinState":[{"pinState":"none"}]}`,
	`{"accessMethodsRequest":[]}`,
	`{"accessMethods":[{"id":"RemoteShipID"}]}`,
	`{"connectionClose":[{"phase":"announce"},{"maxTime":500}]}`,
	`{"data":[{"header":[{"protocolId":"ee1.0"}]},{"payload":{"datagram":[{"header":[]},{"payload":[]}]}}]}`,
	"{\"data\":[{\"header\":[{\"protocolId\":\"ee1.0\"}]},{\"payload\":{}}]}\x00",
	`{}`,
	`[]`,
	`[[],[{}]]`,
	`{"a":"[{]}"}`,
}

// A message a peer can make valid JSON of must stay valid JSON.
func FuzzJsonFromEEBUSJson(f *testing.F) {
	for _, seed := range fuzzSeeds {
		f.Add([]byte(seed))
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		out := JsonFromEEBUSJson(data)

		if json.Valid(bytes.Trim(data, "\x00")) && !json.Valid(out) {
			t.Fatalf("valid json %q became invalid: %q", data, out)
		}
	})
}

// SHIP messages are objects with a single root member: those must convert to valid JSON.
func FuzzJsonIntoEEBUSJson(f *testing.F) {
	for _, seed := range fuzzSeeds {
		f.Add([]byte(seed))
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		out, err := JsonIntoEEBUSJson(data)

		var root map[string]json.RawMessage
		if err != nil || json.Unmarshal(data, &root) != nil || len(root) != 1 {
			return
		}

		if !json.Valid([]byte(out)) {
			t.Fatalf("json %q became invalid: %q", data, out)
		}
		if back := JsonFromEEBUSJson([]byte(out)); !json.Valid(back) {
			t.Fatalf("json %q does not survive the round trip: %q", data, back)
		}
	})
}

// Whatever a peer sends in whatever handshake state, the connection must not panic.
func FuzzHandleIncomingWebsocketMessage(f *testing.F) {
	for _, seed := range fuzzSeeds {
		for state := range uint8(model.SmeStateError) + 1 {
			f.Add(state, true, append([]byte{model.MsgTypeControl}, seed...))
		}
		f.Add(uint8(model.SmeStateComplete), false, append([]byte{model.MsgTypeData}, seed...))
		f.Add(uint8(model.SmeStateComplete), false, append([]byte{model.MsgTypeEnd}, seed...))
	}
	f.Add(uint8(model.CmiStateServerWait), true, []byte{model.MsgTypeInit, 0})
	f.Add(uint8(model.CmiStateClientWait), false, []byte{model.MsgTypeInit, 0})
	f.Add(uint8(model.CmiStateInitStart), true, []byte{})

	f.Fuzz(func(t *testing.T, state uint8, server bool, message []byte) {
		reader := mocks.NewShipConnectionDataReaderInterface(t)
		reader.EXPECT().HandleShipPayloadMessage(mock.Anything).Return().Maybe()

		infoProvider := mocks.NewShipConnectionInfoProviderInterface(t)
		infoProvider.EXPECT().HandleShipHandshakeStateUpdate(mock.Anything, mock.Anything).Return().Maybe()
		infoProvider.EXPECT().HandleConnectionClosed(mock.Anything, mock.Anything).Return().Maybe()
		infoProvider.EXPECT().IsRemoteServiceForSKIPaired(mock.Anything).Return(true).Maybe()
		infoProvider.EXPECT().AllowWaitingForTrust(mock.Anything).Return(true).Maybe()
		infoProvider.EXPECT().IsAutoAcceptEnabled().Return(false).Maybe()
		infoProvider.EXPECT().SetupRemoteService(mock.Anything, mock.Anything).Return(reader).Maybe()

		writer := mocks.NewWebsocketDataWriterInterface(t)
		writer.EXPECT().InitDataProcessing(mock.Anything).Return().Maybe()
		writer.EXPECT().WriteMessageToWebsocketConnection(mock.Anything).Return(nil).Maybe()
		writer.EXPECT().IsDataConnectionClosed().Return(false, nil).Maybe()
		writer.EXPECT().CloseDataConnection(mock.Anything, mock.Anything).Return().Maybe()

		role := ShipRoleClient
		if server {
			role = ShipRoleServer
		}

		conn := NewConnectionHandler(infoProvider, writer, role, "LocalShipID", "RemoteSKI", "RemoteShipID")
		conn.setDataReader(reader)
		conn.smeState = model.ShipMessageExchangeState(state) % (model.SmeStateError + 1)

		conn.HandleIncomingWebsocketMessage(message)

		// stops the handshake timers the message may have started
		conn.CloseConnection(false, 0, "")
	})
}
