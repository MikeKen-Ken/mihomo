package process

import (
	"fmt"
	"net/netip"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"

	"github.com/metacubex/mihomo/log"

	"golang.org/x/sys/windows"
)

const (
	tcpTableFunc      = "GetExtendedTcpTable"
	tcpTablePidConn   = 4
	udpTableFunc      = "GetExtendedUdpTable"
	udpTablePid       = 1
	queryProcNameFunc = "QueryFullProcessImageNameW"

	winTableSnapshotTTL = 30 * time.Millisecond
	winPidPathTTL       = 5 * time.Second
	winUdpCacheTTL      = 2 * time.Second
	winCacheCap         = 512
)

type tableSnapshot struct {
	mu        sync.RWMutex
	refreshMu sync.Mutex
	buf       []byte
	fetchedAt int64
	sizeHint  atomic.Uint32
}

type winPidPathEntry struct {
	path string
	exp  int64
}

type winUdpKey struct {
	ip   netip.Addr
	port uint16
}

type winUdpEntry struct {
	path string
	exp  int64
}

var (
	getExTCPTable uintptr
	getExUDPTable uintptr
	queryProcName uintptr

	once sync.Once

	winTableSnaps [4]tableSnapshot // index: (isV4?1:0) | (isTCP?2:0)

	winPidPathMu    sync.RWMutex
	winPidPathCache = make(map[uint32]winPidPathEntry)

	winUdpMu    sync.RWMutex
	winUdpCache = make(map[winUdpKey]winUdpEntry)
)

func init() {
	// Initialize sensible starting table buffer sizes so steady-state calls succeed in 1 syscall.
	winTableSnaps[0].sizeHint.Store(16 * 1024) // udp6
	winTableSnaps[1].sizeHint.Store(16 * 1024) // udp4
	winTableSnaps[2].sizeHint.Store(64 * 1024) // tcp6
	winTableSnaps[3].sizeHint.Store(64 * 1024) // tcp4
}

func tableSnapIndex(isV4, isTCP bool) int {
	idx := 0
	if isV4 {
		idx |= 1
	}
	if isTCP {
		idx |= 2
	}
	return idx
}

func resolveSocketByNetlink(network string, ip netip.Addr, srcPort int) (uint32, uint32, error) {
	return 0, 0, ErrPlatformNotSupport
}

func initWin32API() error {
	h, err := windows.LoadLibrary("iphlpapi.dll")
	if err != nil {
		return fmt.Errorf("LoadLibrary iphlpapi.dll failed: %s", err.Error())
	}

	getExTCPTable, err = windows.GetProcAddress(h, tcpTableFunc)
	if err != nil {
		return fmt.Errorf("GetProcAddress of %s failed: %s", tcpTableFunc, err.Error())
	}

	getExUDPTable, err = windows.GetProcAddress(h, udpTableFunc)
	if err != nil {
		return fmt.Errorf("GetProcAddress of %s failed: %s", udpTableFunc, err.Error())
	}

	h, err = windows.LoadLibrary("kernel32.dll")
	if err != nil {
		return fmt.Errorf("LoadLibrary kernel32.dll failed: %s", err.Error())
	}

	queryProcName, err = windows.GetProcAddress(h, queryProcNameFunc)
	if err != nil {
		return fmt.Errorf("GetProcAddress of %s failed: %s", queryProcNameFunc, err.Error())
	}

	return nil
}

func findProcessName(network string, ip netip.Addr, srcPort int) (uint32, string, error) {
	once.Do(func() {
		err := initWin32API()
		if err != nil {
			log.Errorln("初始化 PROCESS-NAME 失败: %s", err.Error())
			log.Warnln("所有 PROCESS-NAME 规则将被跳过")
			return
		}
	})
	family := windows.AF_INET
	if ip.Is6() {
		family = windows.AF_INET6
	}

	var class int
	var fn uintptr
	switch network {
	case TCP:
		fn = getExTCPTable
		class = tcpTablePidConn
	case UDP:
		fn = getExUDPTable
		class = udpTablePid
	default:
		return 0, "", ErrInvalidNetwork
	}

	isV4 := family == windows.AF_INET
	isTCP := network == TCP
	if !isTCP {
		uk := winUdpKey{ip: ip.Unmap(), port: uint16(srcPort)}
		now := time.Now().UnixNano()
		winUdpMu.RLock()
		ent, ok := winUdpCache[uk]
		winUdpMu.RUnlock()
		if ok && ent.exp > now {
			return 0, ent.path, nil
		}
	}

	s := newSearcher(isV4, isTCP)
	snap := &winTableSnaps[tableSnapIndex(isV4, isTCP)]
	pid, err := findPidInSnapshot(snap, fn, family, class, s, ip, uint16(srcPort))
	if err != nil {
		return 0, "", err
	}
	pp, err := getExecPathFromPID(pid)
	if err == nil && !isTCP && pp != "" {
		uk := winUdpKey{ip: ip.Unmap(), port: uint16(srcPort)}
		now := time.Now().UnixNano()
		winUdpMu.Lock()
		if len(winUdpCache) >= winCacheCap {
			for k, v := range winUdpCache {
				if v.exp <= now {
					delete(winUdpCache, k)
				}
			}
			if len(winUdpCache) >= winCacheCap {
				clear(winUdpCache)
			}
		}
		winUdpCache[uk] = winUdpEntry{path: pp, exp: now + int64(winUdpCacheTTL)}
		winUdpMu.Unlock()
	}
	return 0, pp, err
}

func findPidInSnapshot(snap *tableSnapshot, fn uintptr, family int, class int, s *searcher, ip netip.Addr, port uint16) (uint32, error) {
	now := time.Now().UnixNano()

	// Fast path: check fresh shared snapshot under RLock (zero syscalls on bursts).
	snap.mu.RLock()
	seenAt := snap.fetchedAt
	if len(snap.buf) > 0 && now-seenAt <= int64(winTableSnapshotTTL) {
		pid, err := s.Search(snap.buf, ip, port)
		snap.mu.RUnlock()
		if err == nil {
			return pid, nil
		}
	} else {
		snap.mu.RUnlock()
	}

	// Miss-through refresh serialized per table family to coalesce concurrent misses.
	snap.refreshMu.Lock()
	defer snap.refreshMu.Unlock()

	snap.mu.RLock()
	if snap.fetchedAt > seenAt && len(snap.buf) > 0 {
		pid, err := s.Search(snap.buf, ip, port)
		snap.mu.RUnlock()
		if err == nil {
			return pid, nil
		}
	} else {
		snap.mu.RUnlock()
	}

	buf, err := getTransportTableWithHint(fn, family, class, &snap.sizeHint)
	if err != nil {
		return 0, err
	}
	fetchedAt := time.Now().UnixNano()

	snap.mu.Lock()
	snap.buf = buf
	snap.fetchedAt = fetchedAt
	snap.mu.Unlock()

	return s.Search(buf, ip, port)
}

type searcher struct {
	itemSize int
	port     int
	ip       int
	ipSize   int
	pid      int
	tcpState int
}

func (s *searcher) Search(b []byte, ip netip.Addr, port uint16) (uint32, error) {
	n := int(readNativeUint32(b[:4]))
	itemSize := s.itemSize
	for i := 0; i < n; i++ {
		row := b[4+itemSize*i : 4+itemSize*(i+1)]

		if s.tcpState >= 0 {
			tcpState := readNativeUint32(row[s.tcpState : s.tcpState+4])
			// MIB_TCP_STATE_ESTAB, only check established connections for TCP
			if tcpState != 5 {
				continue
			}
		}

		// according to MSDN, only the lower 16 bits of dwLocalPort are used and the port number is in network endian.
		// this field can be illustrated as follows depends on different machine endianess:
		//     little endian: [ MSB LSB  0   0  ]   interpret as native uint32 is ((LSB<<8)|MSB)
		//       big  endian: [  0   0  MSB LSB ]   interpret as native uint32 is ((MSB<<8)|LSB)
		// so we need an syscall.Ntohs on the lower 16 bits after read the port as native uint32
		srcPort := syscall.Ntohs(uint16(readNativeUint32(row[s.port : s.port+4])))
		if srcPort != port {
			continue
		}

		srcIP, _ := netip.AddrFromSlice(row[s.ip : s.ip+s.ipSize])
		srcIP = srcIP.Unmap()
		// windows binds an unbound udp socket to 0.0.0.0/[::] while first sendto
		if ip != srcIP && (!srcIP.IsUnspecified() || s.tcpState != -1) {
			continue
		}

		pid := readNativeUint32(row[s.pid : s.pid+4])
		return pid, nil
	}
	return 0, ErrNotFound
}

func newSearcher(isV4, isTCP bool) *searcher {
	var itemSize, port, ip, ipSize, pid int
	tcpState := -1
	switch {
	case isV4 && isTCP:
		// struct MIB_TCPROW_OWNER_PID
		itemSize, port, ip, ipSize, pid, tcpState = 24, 8, 4, 4, 20, 0
	case isV4 && !isTCP:
		// struct MIB_UDPROW_OWNER_PID
		itemSize, port, ip, ipSize, pid = 12, 4, 0, 4, 8
	case !isV4 && isTCP:
		// struct MIB_TCP6ROW_OWNER_PID
		itemSize, port, ip, ipSize, pid, tcpState = 56, 20, 0, 16, 52, 48
	case !isV4 && !isTCP:
		// struct MIB_UDP6ROW_OWNER_PID
		itemSize, port, ip, ipSize, pid = 28, 20, 0, 16, 24
	}

	return &searcher{
		itemSize: itemSize,
		port:     port,
		ip:       ip,
		ipSize:   ipSize,
		pid:      pid,
		tcpState: tcpState,
	}
}

func getTransportTableWithHint(fn uintptr, family int, class int, sizeHint *atomic.Uint32) ([]byte, error) {
	hint := sizeHint.Load()
	if hint < 4096 {
		hint = 4096
	}
	for size, buf := hint, make([]byte, hint); ; {
		ptr := unsafe.Pointer(&buf[0])
		err, _, _ := syscall.Syscall6(fn, 6, uintptr(ptr), uintptr(unsafe.Pointer(&size)), 0, uintptr(family), uintptr(class), 0)

		switch err {
		case 0:
			// Keep hint slightly above observed table size (bounded) to avoid 2nd syscall on slight growth.
			next := size + size/4
			if next < 4096 {
				next = 4096
			} else if next > 16*1024*1024 {
				next = 16 * 1024 * 1024
			}
			sizeHint.Store(next)
			return buf, nil
		case uintptr(syscall.ERROR_INSUFFICIENT_BUFFER):
			if size < 8 {
				size = 8
			}
			next := size + size/4
			if next < size {
				next = size
			}
			size = next
			buf = make([]byte, size)
		default:
			return nil, fmt.Errorf("syscall error: %d", err)
		}
	}
}

func getTransportTable(fn uintptr, family int, class int) ([]byte, error) {
	var hint atomic.Uint32
	hint.Store(64 * 1024)
	return getTransportTableWithHint(fn, family, class, &hint)
}

func readNativeUint32(b []byte) uint32 {
	return *(*uint32)(unsafe.Pointer(&b[0]))
}

func getExecPathFromPID(pid uint32) (string, error) {
	// kernel process starts with a colon in order to distinguish with normal processes
	switch pid {
	case 0:
		// reserved pid for system idle process
		return ":System Idle Process", nil
	case 4:
		// reserved pid for windows kernel image
		return ":System", nil
	}
	now := time.Now().UnixNano()
	winPidPathMu.RLock()
	ent, ok := winPidPathCache[pid]
	winPidPathMu.RUnlock()
	if ok && ent.exp > now {
		return ent.path, nil
	}

	h, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, pid)
	if err != nil {
		return "", err
	}
	defer windows.CloseHandle(h)

	buf := make([]uint16, syscall.MAX_LONG_PATH)
	size := uint32(len(buf))
	r1, _, err := syscall.Syscall6(
		queryProcName, 4,
		uintptr(h),
		uintptr(0),
		uintptr(unsafe.Pointer(&buf[0])),
		uintptr(unsafe.Pointer(&size)),
		0, 0)
	if r1 == 0 {
		return "", err
	}
	pp := syscall.UTF16ToString(buf[:size])
	winPidPathMu.Lock()
	if len(winPidPathCache) >= winCacheCap {
		for k, v := range winPidPathCache {
			if v.exp <= now {
				delete(winPidPathCache, k)
			}
		}
		if len(winPidPathCache) >= winCacheCap {
			clear(winPidPathCache)
		}
	}
	winPidPathCache[pid] = winPidPathEntry{path: pp, exp: now + int64(winPidPathTTL)}
	winPidPathMu.Unlock()
	return pp, nil
}
