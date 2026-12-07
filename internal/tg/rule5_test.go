package tg

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
)

// AGENTS.md rule 5: every Telegram call goes through one Transport interface,
// so tests can swap in the mock. A second interface of that name, with its
// own copy of the gotd glue behind it, is a way around the mock and the pool.
func TestOnlyThisPackageDeclaresATransportInterface(t *testing.T) {
	root := filepath.Join("..", "..")
	here, _ := filepath.Abs(".")
	fset := token.NewFileSet()
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if n := d.Name(); n == ".git" || n == "bin" || n == "vendor" {
				return filepath.SkipDir
			}
			return nil
		}
		abs, _ := filepath.Abs(filepath.Dir(p))
		if !strings.HasSuffix(p, ".go") || strings.HasSuffix(p, "_test.go") || abs == here {
			return nil
		}
		f, err := parser.ParseFile(fset, p, nil, 0)
		if err != nil {
			return err
		}
		for _, decl := range f.Decls {
			g, ok := decl.(*ast.GenDecl)
			if !ok {
				continue
			}
			for _, spec := range g.Specs {
				if ts, ok := spec.(*ast.TypeSpec); ok && ts.Name.Name == "Transport" {
					if _, isIface := ts.Type.(*ast.InterfaceType); isIface {
						t.Errorf("%s declares its own Transport interface; use internal/tg.Transport", p)
					}
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
