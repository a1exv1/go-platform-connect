package connectx

// CORSAllowedHeaders — заголовки запросов протоколов Connect и gRPC-Web для
// Access-Control-Allow-Headers (документация connectrpc.com/docs/cors).
// Передаются ядру: httpserver.WithCORSHeaders(CORSAllowedHeaders(),
// CORSExposedHeaders()). Свои заголовки сервиса (Authorization и др.)
// добавляются в конфиге CORS ядра. Каждый вызов возвращает новый срез.
func CORSAllowedHeaders() []string {
	return []string{
		"Content-Type",             // все протоколы
		"Connect-Protocol-Version", // Connect
		"Connect-Timeout-Ms",       // Connect
		"Grpc-Timeout",             // gRPC-Web
		"X-Grpc-Web",               // gRPC-Web
		"X-User-Agent",             // все протоколы
	}
}

// CORSExposedHeaders — заголовки ответа gRPC-Web для
// Access-Control-Expose-Headers: без них браузер не видит статус вызова.
// Каждый вызов возвращает новый срез.
func CORSExposedHeaders() []string {
	return []string{"Grpc-Status", "Grpc-Message", "Grpc-Status-Details-Bin"}
}
