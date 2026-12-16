// SPDX-License-Identifier: Apache-2.0
// Test-only bridge to upstream conf. Does not run as part of the Rust server.
package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats-server/v2/conf"
)

type tokenValue interface {
	Value() any
	IsUsedVariable() bool
	Line() int
	Position() int
}

func schema(v any, types, pos *strings.Builder, entry bool) {
	if t, ok := v.(tokenValue); ok {
		if entry {
			fmt.Fprintf(pos, "%d:%d:%t;", t.Line(), t.Position(), t.IsUsedVariable())
		}
		v = t.Value()
	}
	switch x := v.(type) {
	case string:
		types.WriteString("s")
	case time.Time:
		types.WriteString("d")
	case int64:
		types.WriteString("i")
	case float64:
		types.WriteString("f")
	case bool:
		types.WriteString("b")
	case []any:
		types.WriteString("[")
		for _, v := range x {
			schema(v, types, pos, false)
		}
		types.WriteString("]")
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		types.WriteString("{")
		for _, k := range keys {
			schema(x[k], types, pos, true)
		}
		types.WriteString("}")
	default:
		panic("unhandled value kind")
	}
}

// Pull literal lexer inputs from the pinned checkout without editing it.
// This extracts data, not code, and never runs the upstream test bodies.
func vectors(dest, source string) {
	fs := token.NewFileSet()
	f, err := parser.ParseFile(fs, source, nil, 0)
	if err != nil {
		panic(err)
	}
	vars := map[string]string{}
	literal := func(expr ast.Expr) (string, bool) {
		if id, ok := expr.(*ast.Ident); ok {
			v, found := vars[id.Name]
			return v, found
		}
		lit, ok := expr.(*ast.BasicLit)
		if !ok || lit.Kind != token.STRING {
			return "", false
		}
		v, e := strconv.Unquote(lit.Value)
		return v, e == nil
	}
	ast.Inspect(f, func(node ast.Node) bool {
		switch n := node.(type) {
		case *ast.ValueSpec:
			if len(n.Names) == 1 && len(n.Values) == 1 {
				if v, ok := literal(n.Values[0]); ok {
					vars[n.Names[0].Name] = v
				}
			}
		case *ast.AssignStmt:
			if len(n.Lhs) == 1 && len(n.Rhs) == 1 {
				if id, ok := n.Lhs[0].(*ast.Ident); ok {
					if v, found := literal(n.Rhs[0]); found {
						vars[id.Name] = v
					}
				}
			}
		case *ast.CallExpr:
			fn, ok := n.Fun.(*ast.Ident)
			if !ok || fn.Name != "lex" || len(n.Args) != 1 {
				break
			}
			if v, found := literal(n.Args[0]); found {
				p := filepath.Join(dest, fmt.Sprintf("lex-%04d.conf", fs.Position(n.Pos()).Line))
				if err := os.WriteFile(p, []byte(v), 0600); err != nil {
					panic(err)
				}
			}
		}
		return true
	})
}

func main() {
	if len(os.Args) == 4 && os.Args[1] == "--vectors" {
		vectors(os.Args[2], os.Args[3])
		return
	}
	scan := bufio.NewScanner(os.Stdin)
	for scan.Scan() {
		c, d, err := conf.ParseFileWithChecksDigest(scan.Text())
		if err != nil {
			fmt.Println("error")
			continue
		}
		text, err := json.Marshal(c)
		if err != nil {
			panic(err)
		}
		var types, pos strings.Builder
		schema(c, &types, &pos, false)
		fmt.Printf("%s\t%s\t%s\t%s\n", d, types.String(), pos.String(), text)
	}
	if err := scan.Err(); err != nil {
		panic(err)
	}
}
