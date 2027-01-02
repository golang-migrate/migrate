package pgx

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/golang-migrate/migrate/v4/database"
)

// AtomicStepMarker opts one migration file into the atomic step. It must be a
// -- comment alone on its line among the comments before the first statement.
const AtomicStepMarker = "-- migrate:atomic-step"

// atomicStepSetting is a transaction-local setting the atomic batch sets first
// and checks just before it writes the version clean. A body that resets it
// (RESET ALL) or ends the implicit transaction early fails that guard, so a
// partial migration never looks clean.
const atomicStepSetting = "migrate.atomic_step"

// atomicGuardText leads the error the batch guard raises when the setting no
// longer holds the version.
const atomicGuardText = "atomic step guard: migrate.atomic_step lost, body reset it or ended its transaction early"

// atomicRowGuardText leads the error the batch raises when the clean version
// write left no matching row, for example because a rule or trigger dropped it.
const atomicRowGuardText = "atomic step guard: clean version row missing after the write"

// maxLexBytes bounds the transaction-control scan of one migration body.
const maxLexBytes = 64 << 20

// ErrAtomicStepTransactionControl reports a marked body that would end the
// implicit transaction of the atomic step itself.
var ErrAtomicStepTransactionControl = errors.New("atomic step: migration body contains top-level transaction control")

// ErrAtomicStepMultiStatement reports x-atomic-step combined with
// x-multi-statement, which splits one file into several transactions.
var ErrAtomicStepMultiStatement = errors.New("x-atomic-step cannot be combined with x-multi-statement")

// ErrAtomicStepStringMode reports standard_conforming_strings off, under
// which the transaction-control scan would misread backslashes in strings.
var ErrAtomicStepStringMode = errors.New("atomic step: standard_conforming_strings must be on")

// hasAtomicStepMarker reports whether the comments before the first statement
// of body hold AtomicStepMarker as a -- comment alone on its line.
func hasAtomicStepMarker(body string) bool {
	l := lexer{src: body}
	lineStart := true
	for l.pos < len(l.src) {
		rest := l.src[l.pos:]
		switch {
		case strings.IndexByte("\n\r", rest[0]) >= 0:
			lineStart = true
			l.pos++
		case strings.IndexByte(" \t\f\v", rest[0]) >= 0:
			l.pos++
		case strings.HasPrefix(rest, "--"):
			if lineStart && isMarkerComment(rest) {
				return true
			}
			l.skipLineComment()
			lineStart = true
		case strings.HasPrefix(rest, "/*"):
			lineStart = false
			if l.skipBlockComment() != nil {
				return false
			}
		default:
			return false
		}
	}
	return false
}

// isMarkerComment reports whether the -- comment opening rest is
// AtomicStepMarker with only white space up to the line end.
func isMarkerComment(rest string) bool {
	if end := strings.IndexAny(rest, "\n\r"); end >= 0 {
		rest = rest[:end]
	}
	return strings.TrimSpace(rest) == AtomicStepMarker
}

// txControlKeywords are statement-leading keywords that end, open or split a
// transaction. PREPARE counts only as PREPARE TRANSACTION 'gid', never as a
// statement named transaction.
var txControlKeywords = map[string]bool{
	"ABORT": true, "BEGIN": true, "COMMIT": true, "END": true,
	"RELEASE": true, "ROLLBACK": true, "SAVEPOINT": true, "START": true,
}

// topLevelTxControl returns the first top-level transaction-control keyword
// of body, or "" when there is none. It skips comments, quoted strings,
// quoted identifiers and dollar-quoted bodies, so PL/pgSQL BEGIN ... END
// blocks inside DO $$ ... $$ do not count. The END that closes a SQL-standard
// BEGIN ATOMIC body of CREATE [OR REPLACE] FUNCTION or PROCEDURE is not top level.
func topLevelTxControl(body string) (string, error) {
	if len(body) > maxLexBytes {
		return "", fmt.Errorf("atomic step: migration body exceeds %d bytes", maxLexBytes)
	}
	lx := lexer{src: body, atStart: true, head: headStart}
	for lx.pos < len(lx.src) {
		kw, err := lx.next()
		if err != nil {
			return "", err
		}
		if kw != "" {
			return kw, nil
		}
	}
	return "", nil
}

type lexer struct {
	src         string
	pos         int
	atStart     bool
	head        headState
	parenDepth  int
	atomicDepth int
}

// headState tracks how far the leading words of a statement match
// CREATE [OR REPLACE] FUNCTION or PROCEDURE, the only statements that open a
// BEGIN ATOMIC body.
type headState uint8

const (
	headDone headState = iota // the statement cannot open a body
	headStart
	headCreate
	headOr
	headReplace
	headRoutine
)

type headStep struct {
	state headState
	word  string
}

// headSteps advances the statement head one upper-case word; a word with no
// entry ends it (headDone, the zero value).
var headSteps = map[headStep]headState{
	{headStart, "CREATE"}:      headCreate,
	{headCreate, "OR"}:         headOr,
	{headOr, "REPLACE"}:        headReplace,
	{headCreate, "FUNCTION"}:   headRoutine,
	{headCreate, "PROCEDURE"}:  headRoutine,
	{headReplace, "FUNCTION"}:  headRoutine,
	{headReplace, "PROCEDURE"}: headRoutine,
}

// next consumes one token and returns a transaction-control keyword when the
// token is one at the start of a statement.
func (l *lexer) next() (string, error) {
	if l.skipTrivia() {
		return "", nil
	}
	c := l.src[l.pos]
	switch {
	case strings.HasPrefix(l.src[l.pos:], "/*"):
		return "", l.skipBlockComment()
	case c == '\'':
		return "", l.skipQuoted('\'', l.escapeString())
	case c == '"':
		return "", l.skipQuoted('"', false)
	case c == '$':
		return "", l.skipDollar()
	case isIdentStart(c):
		return l.word(), nil
	default:
		l.punct(c)
		return "", nil
	}
}

// punct consumes one other byte and tracks parenthesis depth, outside of
// which BEGIN ATOMIC opens a body.
func (l *lexer) punct(c byte) {
	l.pos++
	l.atStart = false
	switch {
	case c == '(':
		l.parenDepth++
	case c == ')' && l.parenDepth > 0:
		l.parenDepth--
	}
}

// skipTrivia consumes one semicolon, whitespace byte or line comment; a
// semicolon starts a new statement with a fresh head outside parentheses.
func (l *lexer) skipTrivia() bool {
	c := l.src[l.pos]
	switch {
	case c == ';':
		l.pos++
		l.atStart = true
		l.head = headStart
		l.parenDepth = 0
	case strings.IndexByte(" \t\n\r\f\v", c) >= 0:
		l.pos++
	case strings.HasPrefix(l.src[l.pos:], "--"):
		l.skipLineComment()
	default:
		return false
	}
	return true
}

// skipLineComment skips a -- comment, which ends at a line feed or carriage return.
func (l *lexer) skipLineComment() {
	end := strings.IndexAny(l.src[l.pos:], "\n\r")
	if end < 0 {
		l.pos = len(l.src)
		return
	}
	l.pos += end + 1
}

// skipBlockComment skips a possibly nested /* ... */ comment.
func (l *lexer) skipBlockComment() error {
	depth := 0
	for l.pos < len(l.src) {
		switch {
		case strings.HasPrefix(l.src[l.pos:], "/*"):
			depth++
			l.pos += 2
		case strings.HasPrefix(l.src[l.pos:], "*/"):
			depth--
			l.pos += 2
			if depth == 0 {
				return nil
			}
		default:
			l.pos++
		}
	}
	return errors.New("atomic step: unterminated block comment")
}

// escapeString reports an E'...' literal, whose backslashes escape.
func (l *lexer) escapeString() bool {
	if l.pos == 0 {
		return false
	}
	p := l.src[l.pos-1]
	if p != 'E' && p != 'e' {
		return false
	}
	return l.pos < 2 || !isIdentCont(l.src[l.pos-2])
}

// skipQuoted moves past a literal quoted with q, honoring doubled quotes, backslash escapes when backslash is set, and continued literals.
func (l *lexer) skipQuoted(q byte, backslash bool) error {
	l.atStart = false
	l.pos++
	for l.pos < len(l.src) {
		c := l.src[l.pos]
		switch {
		case backslash && c == '\\':
			l.pos += 2
		case c == q && l.pos+1 < len(l.src) && l.src[l.pos+1] == q:
			l.pos += 2
		case c == q:
			l.pos++
			if !l.continued(q) {
				return nil
			}
		default:
			l.pos++
		}
	}
	return fmt.Errorf("atomic step: unterminated %c quote", q)
}

// continued moves past a quote that resumes the literal after whitespace with a
// newline (PostgreSQL quotecontinue); the literal keeps its escape mode.
func (l *lexer) continued(q byte) bool {
	if q != '\'' {
		return false
	}
	newline := false
	i := l.pos
	for i < len(l.src) {
		c := l.src[i]
		switch {
		case c == '\n' || c == '\r':
			newline = true
			i++
		case strings.IndexByte(" \t\f\v", c) >= 0:
			i++
		case strings.HasPrefix(l.src[i:], "--"):
			end := strings.IndexAny(l.src[i:], "\n\r")
			if end < 0 {
				return false
			}
			i += end
		case c == q && newline:
			l.pos = i + 1
			return true
		default:
			return false
		}
	}
	return false
}

// skipDollar skips a $tag$ ... $tag$ body; a $1 parameter is one character.
func (l *lexer) skipDollar() error {
	l.atStart = false
	end := l.pos + 1
	for end < len(l.src) && l.src[end] != '$' && isIdentPart(l.src[end]) {
		end++
	}
	if end >= len(l.src) || l.src[end] != '$' || (end > l.pos+1 && isDigit(l.src[l.pos+1])) {
		l.pos++
		return nil
	}
	tag := l.src[l.pos : end+1]
	closeAt := strings.Index(l.src[end+1:], tag)
	if closeAt < 0 {
		return fmt.Errorf("atomic step: unterminated dollar quote %s", tag)
	}
	l.pos = end + 1 + closeAt + len(tag)
	return nil
}

// word consumes an identifier or keyword; as in PostgreSQL, a $ after the
// first character continues it, so no $tag$ starts inside an identifier.
func (l *lexer) word() string {
	start := l.pos
	for l.pos < len(l.src) && isIdentCont(l.src[l.pos]) {
		l.pos++
	}
	w := l.src[start:l.pos]
	if l.closesBody(w) || l.opensBody(w) {
		return ""
	}
	l.trackHead(w)
	if !l.atStart {
		return ""
	}
	l.atStart = false
	kw := strings.ToUpper(w)
	if kw == "PREPARE" && l.preparesTransaction() {
		return "PREPARE TRANSACTION"
	}
	if txControlKeywords[kw] {
		return kw
	}
	return ""
}

// closesBody reports an END at statement start that closes an open BEGIN
// ATOMIC body. The grammar ends every body statement with a semicolon, so the
// closing END always starts a statement and an END elsewhere is a column
// label, an alias or a CASE end.
func (l *lexer) closesBody(w string) bool {
	if !l.atStart || l.atomicDepth == 0 || !strings.EqualFold(w, "END") {
		return false
	}
	l.atomicDepth--
	l.atStart, l.head = false, headDone
	return true
}

// opensBody consumes BEGIN ATOMIC when it opens a body. As in psql's
// psqlscan.l, only a CREATE [OR REPLACE] FUNCTION or PROCEDURE statement
// outside parentheses opens one; the first body statement starts after ATOMIC.
func (l *lexer) opensBody(w string) bool {
	if l.head != headRoutine || l.parenDepth > 0 || !strings.EqualFold(w, "BEGIN") {
		return false
	}
	end, ok := l.wordAfter("ATOMIC")
	if !ok {
		return false
	}
	l.pos, l.atStart, l.head = end, true, headStart
	l.atomicDepth++
	return true
}

// trackHead advances the statement head by word w.
func (l *lexer) trackHead(w string) {
	if l.head == headDone || l.head == headRoutine {
		return
	}
	l.head = headSteps[headStep{l.head, strings.ToUpper(w)}]
}

// preparesTransaction reports PREPARE TRANSACTION 'gid'. AS or ( after
// TRANSACTION makes TRANSACTION a prepared-statement name (PostgreSQL
// PrepareStmt); anything else after it counts as transaction control.
func (l *lexer) preparesTransaction() bool {
	end, ok := l.wordAfter("TRANSACTION")
	if !ok {
		return false
	}
	probe := lexer{src: l.src, pos: end}
	if _, named := probe.wordAfter("AS"); named {
		return false
	}
	if probe.skipGap() != nil {
		return true
	}
	return !strings.HasPrefix(probe.src[probe.pos:], "(")
}

// wordAfter reports whether the next word of the same statement, after
// whitespace and comments, is want, and where it ends; an unterminated
// comment fails the main scan.
func (l *lexer) wordAfter(want string) (int, bool) {
	probe := lexer{src: l.src, pos: l.pos}
	if probe.skipGap() != nil {
		return 0, false
	}
	rest := probe.src[probe.pos:]
	if len(rest) < len(want) || !strings.EqualFold(rest[:len(want)], want) {
		return 0, false
	}
	if len(rest) > len(want) && isIdentCont(rest[len(want)]) {
		return 0, false
	}
	return probe.pos + len(want), true
}

// skipGap skips whitespace and comments, stopping at a token or semicolon;
// PostgreSQL reads a comment as whitespace.
func (l *lexer) skipGap() error {
	for l.pos < len(l.src) && l.src[l.pos] != ';' {
		if strings.HasPrefix(l.src[l.pos:], "/*") {
			if err := l.skipBlockComment(); err != nil {
				return err
			}
		} else if !l.skipTrivia() {
			return nil
		}
	}
	return nil
}

// isIdentStart reports a byte that can start an unquoted identifier.
func isIdentStart(c byte) bool {
	return c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c >= 0x80
}

// isIdentPart reports a letter, underscore, digit or non-ASCII byte inside an unquoted identifier.
func isIdentPart(c byte) bool { return isIdentStart(c) || isDigit(c) }

// isIdentCont reports a byte that continues an unquoted identifier.
func isIdentCont(c byte) bool { return isIdentPart(c) || c == '$' }

// isDigit reports an ASCII digit.
func isDigit(c byte) bool { return c >= '0' && c <= '9' }

// atomicBatch builds the simple-protocol batch that runs body and writes
// version as clean in one implicit transaction. The batch writes version dirty
// before body, so a body that ends the transaction early and then fails still
// leaves that dirty row committed; a plain failure rolls it back with the rest.
// A guard statement before the clean write fails the batch unless the setting
// still holds version, so a body that resets it rolls back whole and an early
// end keeps the committed dirty row. A last check fails the batch unless the
// clean row is there (no row for a nil version), so a rule or trigger that
// drops the clean write rolls the body back instead of committing it without
// a version row. Both guards cast text that reads the setting, so PostgreSQL
// cannot fold the cast at plan time and raise it whatever WHERE says. It
// returns the batch and the rune length of the prefix before body, for
// error positions.
func (p *Postgres) atomicBatch(body string, version int) (string, int) {
	table := quoteIdentifier(p.config.migrationsSchemaName) + `.` + quoteIdentifier(p.config.migrationsTableName)
	prefix := fmt.Sprintf("SELECT set_config('%s', '%d', true);\nDELETE FROM %s;\nINSERT INTO %s (version, dirty) VALUES (%d, true);\n",
		atomicStepSetting, version, table, table, version)
	// As in writeVersion, a clean nil version keeps no row.
	suffix := fmt.Sprintf("\n;\nSELECT CAST('%[1]s: ' || coalesce(current_setting('%[2]s', true), 'unset') AS int) WHERE current_setting('%[2]s', true) IS DISTINCT FROM '%[3]d';\nTRUNCATE %[4]s;\nINSERT INTO %[4]s (version, dirty) SELECT %[3]d, false WHERE %[3]d >= 0;\nSELECT CAST('%[5]s: ' || coalesce(current_setting('%[2]s', true), 'unset') AS int) WHERE NOT (CASE WHEN %[3]d >= 0 THEN EXISTS (SELECT 1 FROM %[4]s WHERE version = %[3]d AND NOT dirty) ELSE NOT EXISTS (SELECT 1 FROM %[4]s) END);",
		atomicGuardText, atomicStepSetting, version, table, atomicRowGuardText)
	return prefix + body + suffix, len([]rune(prefix))
}

// runAtomic runs body and the clean version write for version in one
// implicit transaction, then reads the version row back as a second check.
func (p *Postgres) runAtomic(body []byte, version int) error {
	if kw, err := topLevelTxControl(string(body)); err != nil {
		return database.Error{OrigErr: err, Err: "atomic step refused", Query: body}
	} else if kw != "" {
		return database.Error{OrigErr: ErrAtomicStepTransactionControl, Err: "atomic step refused: " + kw, Query: body}
	}
	batch, prefixLen := p.atomicBatch(string(body), version)
	if err := p.execStatement(batch, body, prefixLen); err != nil {
		return err
	}
	got, dirty, err := p.Version()
	if err != nil {
		return err
	}
	if dirty || got != version {
		return database.Error{
			OrigErr: ErrAtomicStepTransactionControl,
			Err:     fmt.Sprintf("atomic step for version %d ended its transaction early; recorded (version %d, dirty %v)", version, got, dirty),
			Query:   body,
		}
	}
	p.atomicDone, p.atomicVersion = true, version
	return nil
}

// atomicSetVersion handles SetVersion under AtomicStep. It reports false when
// the default write applies.
func (p *Postgres) atomicSetVersion(version int, dirty bool) bool {
	if dirty {
		p.atomicDone = false
		if version < database.NilVersion {
			p.atomicHasPending = false
			return false
		}
		p.atomicPending, p.atomicHasPending = version, true
		return true
	}
	if p.atomicDone && p.atomicVersion == version {
		p.atomicDone = false
		return true
	}
	p.atomicDone, p.atomicHasPending = false, false
	return false
}

// runPending runs the migration body for the stashed dirty version: a marked
// body in one atomic step, any other body after the dirty write as before.
func (p *Postgres) runPending(migration io.Reader) error {
	version := p.atomicPending
	p.atomicHasPending = false
	body, err := io.ReadAll(migration)
	if err != nil {
		return err
	}
	if !hasAtomicStepMarker(string(body)) {
		if err := p.writeVersion(version, true); err != nil {
			return err
		}
		return p.runStatement(body)
	}
	if err := p.requireConformingStrings(); err != nil {
		return database.Error{OrigErr: err, Err: "atomic step refused", Query: body}
	}
	return p.runAtomic(body, version)
}

// requireConformingStrings refuses the atomic step unless plain string
// literals treat backslashes literally, as the scan assumes.
func (p *Postgres) requireConformingStrings() error {
	var mode string
	if err := p.conn.QueryRowContext(context.Background(), "SELECT current_setting('standard_conforming_strings')").Scan(&mode); err != nil {
		return fmt.Errorf("unable to read standard_conforming_strings: %w", err)
	}
	if mode != "on" {
		return ErrAtomicStepStringMode
	}
	return nil
}
