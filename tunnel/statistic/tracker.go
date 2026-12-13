package statistic

import (
	"io"
	"net"
	"time"

	"github.com/metacubex/mihomo/common/atomic"
	"github.com/metacubex/mihomo/common/buf"
	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"

	"github.com/gofrs/uuid/v5"
)

type Tracker interface {
	ID() string
	Close() error
	Info() *TrackerInfo
	C.Connection
}

type TrackerInfo struct {
	UUID          uuid.UUID    `json:"id"`
	id            string
	Metadata      *C.Metadata  `json:"metadata"`
	UploadTotal   atomic.Int64 `json:"upload"`
	DownloadTotal atomic.Int64 `json:"download"`
	Start         time.Time    `json:"start"`
	Chain         C.Chain      `json:"chains"`
	ProviderChain C.Chain      `json:"providerChains"`
	Rule          string       `json:"rule"`
	RulePayload   string       `json:"rulePayload"`
	RuleDetail    string       `json:"ruleDetail,omitempty"` // detailed match info for RULE-SET (e.g., "DOMAIN-SUFFIX,example.com")
}

type tcpTracker struct {
	C.Conn `json:"-"`
	*TrackerInfo
	manager *Manager

	leafDownCounter *atomic.Int64 `json:"-"`
	pushToManager   bool          `json:"-"`
	trackHealthy    bool          `json:"-"`
}

func chainAllowsTrafficHealthy(chain C.Chain) bool {
	if len(chain) == 0 {
		return false
	}
	for _, name := range chain {
		switch name {
		case "REJECT", "REJECT-DROP", "PASS":
			return false
		}
	}
	return true
}

func (tt *tcpTracker) ID() string {
	if tt.TrackerInfo != nil && tt.TrackerInfo.id != "" {
		return tt.TrackerInfo.id
	}
	return tt.UUID.String()
}

func (tt *tcpTracker) Info() *TrackerInfo {
	return tt.TrackerInfo
}

func (tt *tcpTracker) Read(b []byte) (int, error) {
	n, err := tt.Conn.Read(b)
	download := int64(n)
	if tt.pushToManager {
		tt.manager.PushDownloaded(download)
	}
	if tt.leafDownCounter != nil && download > 0 {
		tt.leafDownCounter.Add(download)
	}
	if tt.trackHealthy && download > 0 {
		tt.manager.notifyTrafficHealthy()
	}
	tt.DownloadTotal.Add(download)
	return n, err
}

func (tt *tcpTracker) ReadBuffer(buffer *buf.Buffer) (err error) {
	before := 0
	if buffer != nil {
		before = buffer.Len()
	}
	err = tt.Conn.ReadBuffer(buffer)
	var download int64
	if buffer != nil && buffer.Len() > before {
		download = int64(buffer.Len() - before)
	}
	if tt.pushToManager && download > 0 {
		tt.manager.PushDownloaded(download)
	}
	if tt.leafDownCounter != nil && download > 0 {
		tt.leafDownCounter.Add(download)
	}
	if tt.trackHealthy && download > 0 {
		tt.manager.notifyTrafficHealthy()
	}
	if download > 0 {
		tt.DownloadTotal.Add(download)
	}
	return
}

func (tt *tcpTracker) UnwrapReader() (io.Reader, []N.CountFunc) {
	return tt.Conn, []N.CountFunc{func(download int64) {
		if tt.pushToManager {
			tt.manager.PushDownloaded(download)
		}
		if tt.leafDownCounter != nil && download > 0 {
			tt.leafDownCounter.Add(download)
		}
		if tt.trackHealthy && download > 0 {
			tt.manager.notifyTrafficHealthy()
		}
		tt.DownloadTotal.Add(download)
	}}
}

func (tt *tcpTracker) Write(b []byte) (int, error) {
	n, err := tt.Conn.Write(b)
	upload := int64(n)
	if tt.pushToManager {
		tt.manager.PushUploaded(upload)
	}
	tt.UploadTotal.Add(upload)
	return n, err
}

func (tt *tcpTracker) WriteBuffer(buffer *buf.Buffer) (err error) {
	var upload int64
	if buffer != nil {
		upload = int64(buffer.Len())
	}
	err = tt.Conn.WriteBuffer(buffer)
	if err == nil && upload > 0 {
		if tt.pushToManager {
			tt.manager.PushUploaded(upload)
		}
		tt.UploadTotal.Add(upload)
	}
	return
}

func (tt *tcpTracker) UnwrapWriter() (io.Writer, []N.CountFunc) {
	return tt.Conn, []N.CountFunc{func(upload int64) {
		if tt.pushToManager {
			tt.manager.PushUploaded(upload)
		}
		tt.UploadTotal.Add(upload)
	}}
}

func (tt *tcpTracker) Close() error {
	tt.manager.Leave(tt)
	return tt.Conn.Close()
}

func (tt *tcpTracker) Upstream() any {
	return tt.Conn
}

func NewTCPTracker(conn C.Conn, manager *Manager, metadata *C.Metadata, rule C.Rule, uploadTotal int64, downloadTotal int64, pushToManager bool) *tcpTracker {
	metadata.RemoteDst = conn.RemoteDestination()

	excl := pushToManager && chainExcludedFromTunnelTotals(conn.Chains())

	id := utils.NewUUIDV4()
	t := &tcpTracker{
		Conn:            conn,
		manager:         manager,
		leafDownCounter: manager.leafCounterFor(conn.Chains()),
		TrackerInfo: &TrackerInfo{
			UUID:          id,
			id:            id.String(),
			Start:         time.Now(),
			Metadata:      metadata,
			Chain:         conn.Chains(),
			ProviderChain: conn.ProviderChains(),
			Rule:          "",
			UploadTotal:   atomic.NewInt64(uploadTotal),
			DownloadTotal: atomic.NewInt64(downloadTotal),
		},
		pushToManager: pushToManager && !excl,
		trackHealthy:  chainAllowsTrafficHealthy(conn.Chains()),
	}

	if t.pushToManager {
		if uploadTotal > 0 {
			manager.PushUploaded(uploadTotal)
		}
		if downloadTotal > 0 {
			manager.PushDownloaded(downloadTotal)
		}
	}

	if rule != nil {
		t.TrackerInfo.Rule = rule.RuleType().String()
		t.TrackerInfo.RulePayload = rule.Payload()
		t.TrackerInfo.RuleDetail = metadata.RuleDetail
	}

	manager.Join(t)
	return t
}

type udpTracker struct {
	C.PacketConn `json:"-"`
	*TrackerInfo
	manager *Manager

	leafDownCounter *atomic.Int64 `json:"-"`
	pushToManager   bool          `json:"-"`
	trackHealthy    bool          `json:"-"`
}

func (ut *udpTracker) ID() string {
	if ut.TrackerInfo != nil && ut.TrackerInfo.id != "" {
		return ut.TrackerInfo.id
	}
	return ut.UUID.String()
}

func (ut *udpTracker) Info() *TrackerInfo {
	return ut.TrackerInfo
}

func (ut *udpTracker) ReadFrom(b []byte) (int, net.Addr, error) {
	n, addr, err := ut.PacketConn.ReadFrom(b)
	download := int64(n)
	if ut.pushToManager {
		ut.manager.PushDownloaded(download)
	}
	if ut.leafDownCounter != nil && download > 0 {
		ut.leafDownCounter.Add(download)
	}
	if ut.trackHealthy && download > 0 {
		ut.manager.notifyTrafficHealthy()
	}
	ut.DownloadTotal.Add(download)
	return n, addr, err
}

func (ut *udpTracker) WaitReadFrom() (data []byte, put func(), addr net.Addr, err error) {
	data, put, addr, err = ut.PacketConn.WaitReadFrom()
	download := int64(len(data))
	if ut.pushToManager {
		ut.manager.PushDownloaded(download)
	}
	if ut.leafDownCounter != nil && download > 0 {
		ut.leafDownCounter.Add(download)
	}
	if ut.trackHealthy && download > 0 {
		ut.manager.notifyTrafficHealthy()
	}
	ut.DownloadTotal.Add(download)
	return
}

func (ut *udpTracker) WriteTo(b []byte, addr net.Addr) (int, error) {
	n, err := ut.PacketConn.WriteTo(b, addr)
	upload := int64(n)
	if ut.pushToManager {
		ut.manager.PushUploaded(upload)
	}
	ut.UploadTotal.Add(upload)
	return n, err
}

func (ut *udpTracker) Close() error {
	ut.manager.Leave(ut)
	return ut.PacketConn.Close()
}

func (ut *udpTracker) Upstream() any {
	return ut.PacketConn
}

func NewUDPTracker(conn C.PacketConn, manager *Manager, metadata *C.Metadata, rule C.Rule, uploadTotal int64, downloadTotal int64, pushToManager bool) *udpTracker {
	metadata.RemoteDst = conn.RemoteDestination()

	excl := pushToManager && chainExcludedFromTunnelTotals(conn.Chains())

	id := utils.NewUUIDV4()
	ut := &udpTracker{
		PacketConn:      conn,
		manager:         manager,
		leafDownCounter: manager.leafCounterFor(conn.Chains()),
		TrackerInfo: &TrackerInfo{
			UUID:          id,
			id:            id.String(),
			Start:         time.Now(),
			Metadata:      metadata,
			Chain:         conn.Chains(),
			ProviderChain: conn.ProviderChains(),
			Rule:          "",
			UploadTotal:   atomic.NewInt64(uploadTotal),
			DownloadTotal: atomic.NewInt64(downloadTotal),
		},
		pushToManager: pushToManager && !excl,
		trackHealthy:  chainAllowsTrafficHealthy(conn.Chains()),
	}

	if ut.pushToManager {
		if uploadTotal > 0 {
			manager.PushUploaded(uploadTotal)
		}
		if downloadTotal > 0 {
			manager.PushDownloaded(downloadTotal)
		}
	}

	if rule != nil {
		ut.TrackerInfo.Rule = rule.RuleType().String()
		ut.TrackerInfo.RulePayload = rule.Payload()
		ut.TrackerInfo.RuleDetail = metadata.RuleDetail
	}

	manager.Join(ut)
	return ut
}
