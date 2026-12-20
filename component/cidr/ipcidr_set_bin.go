package cidr

import (
	"encoding/binary"
	"errors"
	"io"
	"net/netip"

	"go4.org/netipx"
)

func (ss *IpCidrSet) WriteBin(w io.Writer) (err error) {
	// version
	_, err = w.Write([]byte{1})
	if err != nil {
		return err
	}

	// rr
	err = binary.Write(w, binary.BigEndian, int64(len(ss.rr)))
	if err != nil {
		return err
	}
	for _, r := range ss.rr {
		err = binary.Write(w, binary.BigEndian, r.From().As16())
		if err != nil {
			return err
		}
		err = binary.Write(w, binary.BigEndian, r.To().As16())
		if err != nil {
			return err
		}
	}

	return nil
}

func ReadIpCidrSet(r io.Reader) (ss *IpCidrSet, err error) {
	// version
	version := make([]byte, 1)
	_, err = io.ReadFull(r, version)
	if err != nil {
		return nil, err
	}
	if version[0] != 1 {
		return nil, errors.New("version is invalid")
	}

	ss = NewIpCidrSet()
	var length int64

	// rr
	err = binary.Read(r, binary.BigEndian, &length)
	if err != nil {
		return nil, err
	}
	if length < 1 || length > 1<<28 {
		return nil, errors.New("length is invalid")
	}
	ss.rr = make([]netipx.IPRange, length)
	const chunkRanges = 1024
	chunk := chunkRanges
	if length < int64(chunk) {
		chunk = int(length)
	}
	buf := make([]byte, chunk*32)
	for i := int64(0); i < length; {
		batch := chunk
		if rem := length - i; rem < int64(batch) {
			batch = int(rem)
		}
		b := buf[:batch*32]
		if _, err = io.ReadFull(r, b); err != nil {
			return nil, err
		}
		for j := 0; j < batch; j++ {
			off := j * 32
			from := netip.AddrFrom16([16]byte(b[off : off+16])).Unmap()
			to := netip.AddrFrom16([16]byte(b[off+16 : off+32])).Unmap()
			ss.rr[i+int64(j)] = netipx.IPRangeFrom(from, to)
		}
		i += int64(batch)
	}

	return ss, nil
}
