package sqlfront

import (
	"errors"
	"fmt"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/analyzer"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/expression/function"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/transform"
)

var (
	// ErrForbidden is returned for statements the frontend refuses even though
	// the engine's read-only mode would allow them (file access, global settings).
	ErrForbidden = errors.New("chronomq sql frontend: statement not allowed")
	// ErrQueryTimeout is returned when a query runs past the configured timeout.
	ErrQueryTimeout = errors.New("chronomq sql frontend: query timed out")
)

// guardRuleID is outside the range of GMS's built-in rule ids.
const guardRuleID analyzer.RuleId = 100_000

// guardRule rejects statements that touch the host or change server-wide state.
// The engine's IsReadOnly flag does not cover these: in go-mysql-server v0.20.0
// SELECT ... INTO OUTFILE, LOAD_FILE() and SET GLOBAL all succeed in read-only mode.
func guardRule(_ *sql.Context, _ *analyzer.Analyzer, n sql.Node, _ *plan.Scope, _ analyzer.RuleSelector, _ *sql.QueryFlags) (sql.Node, transform.TreeIdentity, error) {
	if err := checkNode(n); err != nil {
		return nil, transform.SameTree, err
	}
	return n, transform.SameTree, nil
}

func checkNode(root sql.Node) error {
	var err error
	transform.Inspect(root, func(n sql.Node) bool {
		if err != nil {
			return false
		}
		switch n := n.(type) {
		case *plan.Into:
			if n.Outfile != "" || n.Dumpfile != "" {
				err = forbidden("SELECT ... INTO OUTFILE/DUMPFILE")
			}
		case *plan.LoadData:
			err = forbidden("LOAD DATA")
		case *plan.Set:
			err = checkSet(n)
		}
		if err != nil {
			return false
		}
		if ex, ok := n.(sql.Expressioner); ok {
			for _, e := range ex.Expressions() {
				if err = checkExpr(e); err != nil {
					return false
				}
			}
		}
		return true
	})
	return err
}

func checkExpr(e sql.Expression) error {
	var err error
	transform.InspectExpr(e, func(e sql.Expression) bool {
		switch e := e.(type) {
		case *function.LoadFile:
			err = forbidden("LOAD_FILE()")
		case *plan.Subquery:
			err = checkNode(e.Query)
		}
		return err != nil
	})
	return err
}

// checkSet allows session and user variables only.
func checkSet(n *plan.Set) error {
	for _, e := range n.Exprs {
		var err error
		transform.InspectExpr(e, func(e sql.Expression) bool {
			if v, ok := e.(*expression.SystemVar); ok && (v.Scope == nil || !v.Scope.IsSessionOnly()) {
				err = forbidden(fmt.Sprintf("SET of non-session variable %s", v.Name))
			}
			return err != nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func forbidden(what string) error {
	return fmt.Errorf("%w: %s", ErrForbidden, what)
}
