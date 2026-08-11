package nasapp

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strings"
	"testing"
)

func TestConnectionArchitectureKeepsLifecycleResponsibilitiesSeparated(t *testing.T) {
	expectedOwners := map[string]string{
		"StartHost":                              "host_lifecycle.go",
		"Stop":                                   "host_lifecycle.go",
		"refreshConcreteLANListeners":            "network_listener_lifecycle.go",
		"StartProxy":                             "local_proxy_server.go",
		"handleProxyRequest":                     "local_proxy_http.go",
		"resolveProxyRequestRoute":               "local_proxy_authorization.go",
		"reconnectTargetForProxy":                "local_proxy_recovery.go",
		"AcquirePeerConnectionV1":                "peer_connection_api.go",
		"startRelayConnectionV1":                 "connection_transaction.go",
		"doConnectWithAttempt":                   "connection_orchestrator.go",
		"connectTargetViaRelay":                  "connection_relay_target.go",
		"commitTargetPeerForAttempt":             "connection_target_transaction.go",
		"DisconnectRelay":                        "connection_disconnect.go",
		"deriveTargetPathSnapshot":               "connection_path_classification.go",
		"captureTransportStateLocked":            "transport_event_publisher.go",
		"resetTransportContractForNewHostLocked": "transport_contract.go",
	}

	owners := make(map[string][]string)
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatalf("glob Go files: %v", err)
	}
	for _, path := range files {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", path, err)
		}
		for _, declaration := range file.Decls {
			function, ok := declaration.(*ast.FuncDecl)
			if !ok {
				continue
			}
			if _, tracked := expectedOwners[function.Name.Name]; tracked {
				owners[function.Name.Name] = append(owners[function.Name.Name], filepath.Base(path))
			}
		}
	}

	for function, expectedFile := range expectedOwners {
		got := owners[function]
		if len(got) != 1 || got[0] != expectedFile {
			t.Errorf("%s owners = %v, want only %s", function, got, expectedFile)
		}
	}
}
