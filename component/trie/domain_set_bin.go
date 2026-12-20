package trie

import (
	"encoding/binary"
	"errors"
	"io"
)

func (ss *DomainSet) WriteBin(w io.Writer) (err error) {
	// version
	_, err = w.Write([]byte{1})
	if err != nil {
		return err
	}

	// leaves
	err = binary.Write(w, binary.BigEndian, int64(len(ss.leaves)))
	if err != nil {
		return err
	}
	for _, d := range ss.leaves {
		err = binary.Write(w, binary.BigEndian, d)
		if err != nil {
			return err
		}
	}

	// labelBitmap
	err = binary.Write(w, binary.BigEndian, int64(len(ss.labelBitmap)))
	if err != nil {
		return err
	}
	for _, d := range ss.labelBitmap {
		err = binary.Write(w, binary.BigEndian, d)
		if err != nil {
			return err
		}
	}

	// labels
	err = binary.Write(w, binary.BigEndian, int64(len(ss.labels)))
	if err != nil {
		return err
	}
	_, err = w.Write(ss.labels)
	if err != nil {
		return err
	}

	return nil
}

func readUint64Slice(r io.Reader, n int64, buf []byte) ([]uint64, error) {
	if n < 1 || n > 1<<28 {
		return nil, errors.New("length is invalid")
	}
	out := make([]uint64, n)
	chunk := len(buf) / 8
	for i := int64(0); i < n; {
		batch := chunk
		if rem := n - i; rem < int64(batch) {
			batch = int(rem)
		}
		b := buf[:batch*8]
		if _, err := io.ReadFull(r, b); err != nil {
			return nil, err
		}
		for j := 0; j < batch; j++ {
			off := j * 8
			out[i+int64(j)] = binary.BigEndian.Uint64(b[off : off+8])
		}
		i += int64(batch)
	}
	return out, nil
}

func ReadDomainSetBin(r io.Reader) (ds *DomainSet, err error) {
	// version
	var version [1]byte
	_, err = io.ReadFull(r, version[:])
	if err != nil {
		return nil, err
	}
	if version[0] != 1 {
		return nil, errors.New("version is invalid")
	}

	ds = &DomainSet{}
	var length int64
	chunkBuf := make([]byte, 8192)

	// leaves
	err = binary.Read(r, binary.BigEndian, &length)
	if err != nil {
		return nil, err
	}
	ds.leaves, err = readUint64Slice(r, length, chunkBuf)
	if err != nil {
		return nil, err
	}

	// labelBitmap
	err = binary.Read(r, binary.BigEndian, &length)
	if err != nil {
		return nil, err
	}
	ds.labelBitmap, err = readUint64Slice(r, length, chunkBuf)
	if err != nil {
		return nil, err
	}

	// labels
	err = binary.Read(r, binary.BigEndian, &length)
	if err != nil {
		return nil, err
	}
	if length < 1 || length > 1<<30 {
		return nil, errors.New("length is invalid")
	}
	ds.labels = make([]byte, length)
	_, err = io.ReadFull(r, ds.labels)
	if err != nil {
		return nil, err
	}

	ds.init()
	return ds, nil
}
