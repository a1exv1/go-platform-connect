// Package archtest проверяет граф зависимостей connectx: в графе пакетов нет
// grpc-go, connect v1, SDK телеметрии, Prometheus и соседних модулей
// платформы; из платформы — только публичные пакеты httpserver и core.
package archtest

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
)

const (
	module       = "github.com/a1exv1/go-platform-connect"
	kernelModule = "github.com/a1exv1/go-platform-httpserver"
	coreModule   = "github.com/a1exv1/go-platform-core"
	// platformPrefix — общий префикс модулей платформы.
	platformPrefix = "github.com/a1exv1/go-platform-"
)

// forbiddenPackages — префиксы пакетов, которых нет в графе корня.
var forbiddenPackages = []string{
	"google.golang.org/grpc",
	"connectrpc.com/otelconnect",
	"connectrpc.com/validate",
	"connectrpc.com/vanguard",
	"go.opentelemetry.io/otel/sdk",
	"go.opentelemetry.io/contrib",
	"github.com/prometheus/",
	"github.com/a1exv1/go-platform-otelx",
	"github.com/a1exv1/go-platform-pg",
}

type pkg struct {
	ImportPath string
	Imports    []string
	Deps       []string
}

// goList выполняет go list один раз на все тесты пакета.
var goList = sync.OnceValues(func() (map[string]pkg, error) {
	cmd := exec.Command("go", "list", "-deps", "-json=ImportPath,Imports,Deps", module)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("go list: %w\n%s", err, stderr.String())
	}
	pkgs := map[string]pkg{}
	dec := json.NewDecoder(bytes.NewReader(out))
	for {
		var p pkg
		if err := dec.Decode(&p); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return nil, fmt.Errorf("decode go list: %w", err)
		}
		pkgs[p.ImportPath] = p
	}
	return pkgs, nil
})

// rootPackage возвращает корневой пакет. Если его нет, тест падает:
// иначе переименование молча отключило бы проверки.
func rootPackage(t *testing.T) pkg {
	t.Helper()
	pkgs, err := goList()
	if err != nil {
		t.Fatal(err)
	}
	p, ok := pkgs[module]
	if !ok {
		t.Fatalf("пакет %s не найден: проверки графа не выполнены", module)
	}
	return p
}

func hasPrefix(s string, prefixes []string) (string, bool) {
	for _, p := range prefixes {
		if strings.HasPrefix(s, p) {
			return p, true
		}
	}
	return "", false
}

// inModule сообщает, принадлежит ли пакет модулю mod.
func inModule(p, mod string) bool {
	return p == mod || strings.HasPrefix(p, mod+"/")
}

func TestRootPackageExists(t *testing.T) {
	t.Parallel()
	rootPackage(t)
}

func TestNoForbiddenPackages(t *testing.T) {
	t.Parallel()
	p := rootPackage(t)
	for _, dep := range p.Deps {
		if prefix, bad := hasPrefix(dep, forbiddenPackages); bad {
			t.Errorf("корень зависит от %s (запрещено %q)", dep, prefix)
		}
		// connect-go v1: тот же префикс пути, что у v2, но без /v2.
		if inModule(dep, "connectrpc.com/connect") && !inModule(dep, "connectrpc.com/connect/v2") {
			t.Errorf("корень зависит от %s: используется только connect-go v2", dep)
		}
	}
}

func TestPlatformDependencies(t *testing.T) {
	t.Parallel()
	p := rootPackage(t)
	for _, dep := range p.Deps {
		if !strings.HasPrefix(dep, platformPrefix) {
			continue
		}
		if !inModule(dep, module) && !inModule(dep, kernelModule) && !inModule(dep, coreModule) {
			t.Errorf("корень зависит от %s: из модулей платформы разрешены только httpserver и core", dep)
		}
	}
}

// TestKernelPublicAPIOnly: адаптер импортирует только публичный пакет ядра.
// Импорт internal/ ядра не скомпилируется; тест фиксирует намерение. Пакеты
// internal/ ядра в Deps законны: их тянет сам пакет ядра.
func TestKernelPublicAPIOnly(t *testing.T) {
	t.Parallel()
	p := rootPackage(t)
	for _, imp := range p.Imports {
		if inModule(imp, kernelModule) && imp != kernelModule {
			t.Errorf("корень импортирует %s: из ядра разрешён только публичный пакет", imp)
		}
	}
	if !slices.Contains(p.Imports, kernelModule) {
		t.Errorf("корень не импортирует %s", kernelModule)
	}
}

// TestKernelAndCoreImported: корень использует ядро и core/health, иначе
// проверки направления пусты.
func TestKernelAndCoreImported(t *testing.T) {
	t.Parallel()
	p := rootPackage(t)
	for _, want := range []string{kernelModule, coreModule + "/health", "connectrpc.com/connect/v2", "connectrpc.com/grpchealth/v2"} {
		if !slices.Contains(p.Deps, want) {
			t.Errorf("корень не зависит от %s", want)
		}
	}
}
