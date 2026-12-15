package process

// parseProcArgsExecPath extracts exec_path from a macOS KERN_PROCARGS2 buffer,
// which starts with an int32 argc followed by the NUL-terminated exec_path.
func parseProcArgsExecPath(buf []byte) (string, error) {
	if len(buf) <= 4 {
		return "", ErrNotFound
	}
	buf = buf[4:]
	end := 0
	for end < len(buf) && buf[end] != 0 {
		end++
	}
	if end == 0 {
		return "", ErrNotFound
	}
	return string(buf[:end]), nil
}
