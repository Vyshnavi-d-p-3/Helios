package promql

import (
	"fmt"
	"strconv"
)

// Functions Helios supports. Aggregations are checked separately.
var rangeFunctions = map[string]bool{
	"rate":             true,
	"irate":            true,
	"increase":         true,
	"avg_over_time":    true,
	"sum_over_time":    true,
	"count_over_time":  true,
	"min_over_time":    true,
	"max_over_time":    true,
	"stddev_over_time": true,
}

var aggregations = map[string]bool{
	"sum":   true,
	"count": true,
	"avg":   true,
	"min":   true,
	"max":   true,
}

// Parse parses a single PromQL expression into an AST.
func Parse(input string) (Expr, error) {
	p := &parser{lex: newLexer(input)}
	expr, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	if t := p.lex.next(); t.kind != tkEOF {
		return nil, &ParseError{Msg: fmt.Sprintf("unexpected token %s after expression", t), Pos: t.pos}
	}
	return expr, nil
}

type parser struct {
	lex *lexer
}

// binPrec returns the binding power of a binary operator token, or 0 if the
// token is not one. Higher binds tighter: `*` and `/` before `+` and `-`.
func binPrec(k tokenKind) (BinOp, int) {
	switch k {
	case tkStar:
		return BinMul, 2
	case tkSlash:
		return BinDiv, 2
	case tkPlus:
		return BinAdd, 1
	case tkMinus:
		return BinSub, 1
	}
	return 0, 0
}

// parseExpr is the top of the grammar:
//
//	expr    = binary
//	binary  = unary (binop unary)*          -- left associative, by precedence
//	unary   = ("-" | "+")? primary
//	primary = "(" expr ")" | funcOrAgg | vectorSelector | number
func (p *parser) parseExpr() (Expr, error) {
	return p.parseBinary(1)
}

// parseBinary is precedence climbing. All operators in this subset are left
// associative, so the recursive call uses prec+1.
func (p *parser) parseBinary(minPrec int) (Expr, error) {
	lhs, err := p.parseUnary()
	if err != nil {
		return nil, err
	}
	for {
		t := p.lex.peekTok()
		op, prec := binPrec(t.kind)
		if prec == 0 || prec < minPrec {
			return lhs, nil
		}
		p.lex.next()
		rhs, err := p.parseBinary(prec + 1)
		if err != nil {
			return nil, err
		}
		lhs = &BinaryExpr{Op: op, LHS: lhs, RHS: rhs}
	}
}

func (p *parser) parseUnary() (Expr, error) {
	t := p.lex.peekTok()
	switch t.kind {
	case tkPlus:
		p.lex.next()
		return p.parseUnary()
	case tkMinus:
		p.lex.next()
		inner, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		// Fold the sign into a literal when we can; otherwise negate by
		// multiplying, which works for vectors too.
		if num, ok := inner.(*NumberLiteral); ok {
			num.Value = -num.Value
			return num, nil
		}
		return &BinaryExpr{Op: BinMul, LHS: &NumberLiteral{Value: -1}, RHS: inner}, nil
	}
	return p.parsePrimary()
}

func (p *parser) parsePrimary() (Expr, error) {
	t := p.lex.peekTok()

	switch t.kind {
	case tkNumber:
		p.lex.next()
		v, err := strconv.ParseFloat(t.val, 64)
		if err != nil {
			return nil, &ParseError{Msg: fmt.Sprintf("invalid number %q", t.val), Pos: t.pos}
		}
		return &NumberLiteral{Value: v}, nil

	case tkLParen:
		p.lex.next()
		inner, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		if err := p.expect(tkRParen, ")"); err != nil {
			return nil, err
		}
		return inner, nil

	case tkIdent:
		// Could be: aggregation, function, or metric name.
		name := t.val
		if aggregations[name] {
			return p.parseAggregation(name)
		}
		if rangeFunctions[name] {
			return p.parseFunction(name)
		}
		return p.parseVectorSelector()

	case tkLBrace:
		// Selector with no metric: {a="1"}
		return p.parseVectorSelector()

	default:
		return nil, &ParseError{Msg: fmt.Sprintf("unexpected %s", t), Pos: t.pos}
	}
}

func (p *parser) parseAggregation(op string) (Expr, error) {
	p.lex.next() // consume the agg name

	agg := &AggregateExpr{Op: op}
	seen := false

	// Optional grouping clause BEFORE the args: `sum by (status) (rate(...))`
	// or `sum without (instance) (rate(...))`.
	if _, err := p.parseGrouping(agg, &seen); err != nil {
		return nil, err
	}

	if err := p.expect(tkLParen, "("); err != nil {
		return nil, err
	}
	inner, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	if err := p.expect(tkRParen, ")"); err != nil {
		return nil, err
	}
	agg.Inner = inner

	// Optional grouping clause AFTER the args: `sum(rate(...)) by (status)`.
	if _, err := p.parseGrouping(agg, &seen); err != nil {
		return nil, err
	}
	return agg, nil
}

// parseGrouping reads an optional `by (...)` or `without (...)` clause into
// agg. Prometheus allows the clause on either side of the argument list but
// not on both, so a second clause is rejected rather than silently winning.
func (p *parser) parseGrouping(agg *AggregateExpr, seen *bool) (bool, error) {
	t := p.lex.peekTok()
	if t.kind != tkBy && t.kind != tkWithout {
		return false, nil
	}
	if *seen {
		return false, &ParseError{
			Msg: "aggregation takes only one by or without clause",
			Pos: t.pos,
		}
	}
	p.lex.next()
	labels, err := p.parseLabelList()
	if err != nil {
		return false, err
	}
	if t.kind == tkWithout {
		agg.HasWithout = true
		agg.Without = labels
	} else {
		agg.By = labels
	}
	*seen = true
	return true, nil
}

func (p *parser) parseFunction(name string) (Expr, error) {
	p.lex.next() // consume the function name
	if err := p.expect(tkLParen, "("); err != nil {
		return nil, err
	}
	arg, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	// Range functions require a range vector argument. Check at parse time
	// for friendlier errors.
	if rangeFunctions[name] {
		vs, ok := arg.(*VectorSelector)
		if !ok || vs.Range == 0 {
			return nil, &ParseError{
				Msg: fmt.Sprintf("%s requires a range vector argument like metric[5m]", name),
			}
		}
	}
	if err := p.expect(tkRParen, ")"); err != nil {
		return nil, err
	}
	return &FunctionCall{Name: name, Arg: arg}, nil
}

func (p *parser) parseVectorSelector() (Expr, error) {
	sel := &VectorSelector{}

	// Optional metric name
	if t := p.lex.peekTok(); t.kind == tkIdent {
		p.lex.next()
		sel.Metric = t.val
	}

	// Optional matchers
	if t := p.lex.peekTok(); t.kind == tkLBrace {
		p.lex.next()
		for {
			if p.lex.peekTok().kind == tkRBrace {
				p.lex.next()
				break
			}
			m, err := p.parseMatcher()
			if err != nil {
				return nil, err
			}
			sel.Matchers = append(sel.Matchers, m)

			t := p.lex.next()
			if t.kind == tkRBrace {
				break
			}
			if t.kind != tkComma {
				return nil, &ParseError{
					Msg: fmt.Sprintf("expected , or } got %s", t), Pos: t.pos,
				}
			}
		}
	}

	if sel.Metric == "" && len(sel.Matchers) == 0 {
		return nil, &ParseError{Msg: "empty selector"}
	}

	// Optional range: [5m]
	if t := p.lex.peekTok(); t.kind == tkLBracket {
		p.lex.next()
		dur, _, err := p.lex.scanDuration()
		if err != nil {
			return nil, &ParseError{Msg: err.Error(), Pos: t.pos}
		}
		d, err := ParseDuration(dur)
		if err != nil {
			return nil, &ParseError{Msg: err.Error(), Pos: t.pos}
		}
		sel.Range = d.Milliseconds()
		if err := p.expect(tkRBracket, "]"); err != nil {
			return nil, err
		}
	}

	return sel, nil
}

func (p *parser) parseMatcher() (Matcher, error) {
	nameTok := p.lex.next()
	if nameTok.kind != tkIdent {
		return Matcher{}, &ParseError{
			Msg: fmt.Sprintf("expected label name, got %s", nameTok), Pos: nameTok.pos,
		}
	}
	opTok := p.lex.next()
	var op MatcherOp
	switch opTok.kind {
	case tkEqual:
		op = MatchEqual
	case tkNotEqual:
		op = MatchNotEqual
	case tkRegex:
		op = MatchRegex
	case tkNotRegex:
		op = MatchNotRegex
	default:
		return Matcher{}, &ParseError{
			Msg: fmt.Sprintf("expected matcher operator, got %s", opTok), Pos: opTok.pos,
		}
	}
	valTok := p.lex.next()
	if valTok.kind != tkString {
		return Matcher{}, &ParseError{
			Msg: fmt.Sprintf("expected quoted string, got %s", valTok), Pos: valTok.pos,
		}
	}
	return Matcher{Name: nameTok.val, Op: op, Value: valTok.val}, nil
}

func (p *parser) parseLabelList() ([]string, error) {
	if err := p.expect(tkLParen, "("); err != nil {
		return nil, err
	}
	var out []string
	for {
		if p.lex.peekTok().kind == tkRParen {
			p.lex.next()
			break
		}
		t := p.lex.next()
		if t.kind != tkIdent {
			return nil, &ParseError{
				Msg: fmt.Sprintf("expected label name in by(), got %s", t), Pos: t.pos,
			}
		}
		out = append(out, t.val)
		t2 := p.lex.next()
		if t2.kind == tkRParen {
			break
		}
		if t2.kind != tkComma {
			return nil, &ParseError{
				Msg: fmt.Sprintf("expected , or ) got %s", t2), Pos: t2.pos,
			}
		}
	}
	return out, nil
}

func (p *parser) expect(k tokenKind, label string) error {
	t := p.lex.next()
	if t.kind != k {
		return &ParseError{
			Msg: fmt.Sprintf("expected %s, got %s", label, t), Pos: t.pos,
		}
	}
	return nil
}
