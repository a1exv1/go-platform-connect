// Package examples — корень модуля примера go-platform-connect.
//
// Кода здесь нет: файл держит директиву генерации. Она запускается из каталога с buf.gen.yaml,
// поэтому задача generate-check общего CI проверяет свежесть каталога gen.
package examples

//go:generate buf generate
