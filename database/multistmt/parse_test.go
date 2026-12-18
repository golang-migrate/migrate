package multistmt_test

import (
	"strings"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/assert"

	"github.com/golang-migrate/migrate/v4/database/multistmt"
)

const maxMigrationSize = 1024

func TestParse(t *testing.T) {
	testCases := []struct {
		name        string
		multiStmt   string
		delimiter   string
		expected    []string
		expectedErr error
	}{
		{name: "single statement, no delimiter", multiStmt: "single statement, no delimiter", delimiter: ";",
			expected: []string{"single statement, no delimiter"}, expectedErr: nil},
		{name: "single statement, one delimiter", multiStmt: "single statement, one delimiter;", delimiter: ";",
			expected: []string{"single statement, one delimiter;"}, expectedErr: nil},
		{name: "two statements, no trailing delimiter", multiStmt: "statement one; statement two", delimiter: ";",
			expected: []string{"statement one;", " statement two"}, expectedErr: nil},
		{name: "two statements, with trailing delimiter", multiStmt: "statement one; statement two;", delimiter: ";",
			expected: []string{"statement one;", " statement two;"}, expectedErr: nil},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			stmts := make([]string, 0, len(tc.expected))
			err := multistmt.Parse(strings.NewReader(tc.multiStmt), []byte(tc.delimiter), maxMigrationSize, func(b []byte) bool {
				stmts = append(stmts, string(b))
				return true
			})
			assert.Equal(t, tc.expectedErr, err)
			assert.Equal(t, tc.expected, stmts)
		})
	}
}

func TestParseDiscontinue(t *testing.T) {
	multiStmt := "statement one; statement two"
	delimiter := ";"
	expected := []string{"statement one;"}

	stmts := make([]string, 0, len(expected))
	err := multistmt.Parse(strings.NewReader(multiStmt), []byte(delimiter), maxMigrationSize, func(b []byte) bool {
		stmts = append(stmts, string(b))
		return false
	})
	assert.Nil(t, err)
	assert.Equal(t, expected, stmts)
}

func TestParseDataAndEOF(t *testing.T) {
	tests := []struct {
		name      string
		input     string
		delimiter string
		expected  []string
	}{
		{"empty", "", ";", []string{}},
		{"empty input and delimiter", "", "", []string{}},
		{"non-empty input and empty delimiter", "SELECT 1", "", []string{"SELECT 1"}},
		{"no delimiter", "SELECT 1", ";", []string{"SELECT 1"}},
		{"trailing delimiter", "SELECT 1;SELECT 2;", ";", []string{"SELECT 1;", "SELECT 2;"}},
		{"no trailing delimiter", "SELECT 1;SELECT 2", ";", []string{"SELECT 1;", "SELECT 2"}},
		{"multiple byte delimiter", "one@@two@@three", "@@", []string{"one@@", "two@@", "three"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			statements := make([]string, 0)
			reader := iotest.DataErrReader(strings.NewReader(tt.input))
			err := multistmt.Parse(reader, []byte(tt.delimiter), maxMigrationSize, func(b []byte) bool {
				statements = append(statements, string(b))
				return true
			})
			assert.NoError(t, err)
			assert.Equal(t, tt.expected, statements)
		})
	}
}

func TestParseDataAndEOFDiscontinue(t *testing.T) {
	var statements []string
	reader := iotest.DataErrReader(strings.NewReader("SELECT 1;SELECT 2;"))
	err := multistmt.Parse(reader, []byte(";"), maxMigrationSize, func(b []byte) bool {
		statements = append(statements, string(b))
		return false
	})
	assert.NoError(t, err)
	assert.Equal(t, []string{"SELECT 1;"}, statements)
}
