package process

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestParseProcArgsExecPath(t *testing.T) {
	t.Run("extracts exec_path after 4-byte argc", func(t *testing.T) {
		buf := append([]byte{1, 0, 0, 0}, []byte("/Applications/RocketX.app/Contents/MacOS/rocketx\x00--flag\x00")...)
		path, err := parseProcArgsExecPath(buf)
		assert.NoError(t, err)
		assert.Equal(t, "/Applications/RocketX.app/Contents/MacOS/rocketx", path)
	})

	t.Run("rejects short or empty exec_path", func(t *testing.T) {
		_, err := parseProcArgsExecPath([]byte{1, 0, 0, 0})
		assert.ErrorIs(t, err, ErrNotFound)

		_, err = parseProcArgsExecPath([]byte{1, 0, 0, 0, 0, 'a'})
		assert.ErrorIs(t, err, ErrNotFound)
	})
}
