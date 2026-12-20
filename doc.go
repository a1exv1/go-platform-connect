// Package connectx — адаптер connect-go v2 к серверу платформы
// go-platform-httpserver.
//
// NewServer создаёт connect.Server с платформенной цепочкой перехватчиков
// (снаружи внутрь): итог RPC для access-log и телеметрии ядра, перевод ошибок
// (WithErrorMapper), восстановление после паники, перехватчики сервиса
// (WithInterceptors). Mount монтирует процедуры на сервер ядра: стриминговые
// живут без дедлайнов сервера и отменяются в начале его остановки, унарные
// дорабатывают. RegisterHealth отвечает по grpc.health.v1 (Check и Watch)
// поверх health.Health из go-platform-core.
//
// Клиенту не уходит ни одна внутренняя ошибка и ни один стек: только
// *connect.Error, созданная сервисом, или код без сообщения.
//
// Рецепты (protovalidate, reflection, otelconnect, CORS, REST) — в README
// модуля.
package connectx
