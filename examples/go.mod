module github.com/a1exv1/go-platform-connect/examples

go 1.26.0

replace github.com/a1exv1/go-platform-connect => ../

tool (
	connectrpc.com/connect/v2/cmd/protoc-gen-connect-go
	google.golang.org/protobuf/cmd/protoc-gen-go
)

require (
	connectrpc.com/connect/v2 v2.2.0
	connectrpc.com/grpchealth/v2 v2.1.0
	github.com/a1exv1/go-platform-connect v0.0.0-00010101000000-000000000000
	github.com/a1exv1/go-platform-core v0.5.0
	github.com/a1exv1/go-platform-httpserver v0.1.1
	go.opentelemetry.io/otel v1.48.0
	google.golang.org/protobuf v1.36.12
)

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/coder/websocket v1.8.15 // indirect
	github.com/go-logr/logr v1.4.4 // indirect
	github.com/go-logr/stdr v1.2.2 // indirect
	go.opentelemetry.io/auto/sdk v1.2.2 // indirect
	go.opentelemetry.io/otel/log v1.48.0 // indirect
	go.opentelemetry.io/otel/metric v1.48.0 // indirect
	go.opentelemetry.io/otel/trace v1.48.0 // indirect
)
