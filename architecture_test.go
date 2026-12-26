package ticklease

import (
	"go/ast"
	"go/build"
	"go/parser"
	"go/token"
	"testing"
)

// Direct database/sql calls bypass the prefix, clock and placeholder rules
// unless routed through the store. Integration tests exercise those rules.
func TestSQLBoundary(t *testing.T) {
	pkg, err := build.ImportDir(".", 0)
	if err != nil {
		t.Fatal(err)
	}
	files := token.NewFileSet()
	for _, name := range pkg.GoFiles {
		file, err := parser.ParseFile(files, name, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			if fn.Recv != nil {
				recv := fn.Recv.List[0].Type
				if ptr, ok := recv.(*ast.StarExpr); ok {
					recv = ptr.X
				}
				if id, ok := recv.(*ast.Ident); ok && (id.Name == "store" || id.Name == "session" || id.Name == "sqlConn") {
					continue
				}
			}
			for n := range ast.Preorder(fn.Body) {
				if sel, ok := n.(*ast.SelectorExpr); ok {
					switch sel.Sel.Name {
					case "Exec", "ExecContext", "Query", "QueryContext", "QueryRow", "QueryRowContext", "Prepare", "PrepareContext":
						t.Errorf("%s: route %s through the store", files.Position(sel.Pos()), sel.Sel.Name)
					}
				}
			}
		}
	}
}
