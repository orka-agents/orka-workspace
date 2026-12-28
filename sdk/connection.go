package workspaceprovider

import (
	"cmp"
	"fmt"
	"strconv"
	"strings"

	"github.com/orka-agents/orka-workspace/sdk/workspaceagent"
)

const (
	// ConnectionDataVersion is the versioned adapter-to-core connection data contract.
	ConnectionDataVersion = workspaceagent.ProtocolVersion

	ConnectionDataVersionKey       = "protocolVersion"
	ConnectionDataEndpointKey      = "endpoint"
	ConnectionDataCAKey            = "ca.crt"
	ConnectionDataHostHeaderKey    = "hostHeader"
	ConnectionDataControlAuthKey   = "controlAuth"
	ConnectionDataAllowInsecureKey = "allowInsecure"
)

// ConnectionData is the public, credential-bearing data stored in the Secret
// referenced by ExecutionWorkspace status.connectionSecretRef. It must never be
// copied into status, logs, or events.
type ConnectionData struct {
	Endpoint      string
	CAData        []byte
	HostHeader    string
	ControlAuth   string
	AllowInsecure bool
}

// ClientConfig converts connection data to the workspace-agent client contract.
// Callers may set Timeout or HTTPClient on the returned value before constructing
// the client.
func (d ConnectionData) ClientConfig() workspaceagent.ClientConfig {
	d = d.normalized()
	return workspaceagent.ClientConfig{Endpoint: d.Endpoint, CAData: d.CAData, AllowInsecure: d.AllowInsecure, HostHeader: d.HostHeader, ControlAuth: d.ControlAuth}
}

// EncodeConnectionData serializes the versioned Secret data map after applying
// the same endpoint and TLS validation used by the public client.
func EncodeConnectionData(data ConnectionData) (map[string][]byte, error) {
	data = data.normalized()
	if err := data.validate(); err != nil {
		return nil, err
	}
	values := map[string][]byte{
		ConnectionDataVersionKey:     []byte(ConnectionDataVersion),
		ConnectionDataEndpointKey:    []byte(data.Endpoint),
		ConnectionDataControlAuthKey: []byte(data.ControlAuth),
	}
	if len(data.CAData) > 0 {
		values[ConnectionDataCAKey] = data.CAData
	}
	if data.HostHeader != "" {
		values[ConnectionDataHostHeaderKey] = []byte(data.HostHeader)
	}
	if data.AllowInsecure {
		values[ConnectionDataAllowInsecureKey] = []byte("true")
	}
	return values, nil
}

// ParseConnectionData validates and decodes an adapter-owned connection Secret.
func ParseConnectionData(values map[string][]byte) (ConnectionData, error) {
	if strings.TrimSpace(string(values[ConnectionDataVersionKey])) != ConnectionDataVersion {
		return ConnectionData{}, fmt.Errorf("workspace connection protocol version is incompatible")
	}
	insecure, err := strconv.ParseBool(cmp.Or(strings.TrimSpace(string(values[ConnectionDataAllowInsecureKey])), "false"))
	if err != nil {
		return ConnectionData{}, fmt.Errorf("workspace connection allowInsecure is invalid")
	}
	data := ConnectionData{
		Endpoint:      string(values[ConnectionDataEndpointKey]),
		CAData:        values[ConnectionDataCAKey],
		HostHeader:    string(values[ConnectionDataHostHeaderKey]),
		ControlAuth:   string(values[ConnectionDataControlAuthKey]),
		AllowInsecure: insecure,
	}.normalized()
	if err := data.validate(); err != nil {
		return ConnectionData{}, err
	}
	return data, nil
}

// normalized returns an independent copy without surrounding whitespace.
func (d ConnectionData) normalized() ConnectionData {
	d.Endpoint, d.HostHeader, d.ControlAuth = strings.TrimSpace(d.Endpoint), strings.TrimSpace(d.HostHeader), strings.TrimSpace(d.ControlAuth)
	d.CAData = append([]byte(nil), d.CAData...)
	return d
}

func (d ConnectionData) validate() error {
	if d.ControlAuth == "" {
		return fmt.Errorf("workspace connection control auth is required")
	}
	if _, err := workspaceagent.NewClient(d.ClientConfig()); err != nil {
		return fmt.Errorf("validate workspace connection data: %w", err)
	}
	return nil
}
