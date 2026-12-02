package log

import (
	"fmt"
	"os"
	"sync"
	stdAtomic "sync/atomic"

	"github.com/metacubex/mihomo/common/observable"

	log "github.com/sirupsen/logrus"
)

var (
	logCh          = make(chan Event, 256)
	source         = observable.NewObservable[Event](logCh)
	level          stdAtomic.Int32
	debugSubMu     sync.Mutex
	debugSubCount  stdAtomic.Int32
	debugSubLookup = map[observable.Subscription[Event]]bool{}
)

func init() {
	level.Store(int32(INFO))
	log.SetOutput(os.Stdout)
	log.SetLevel(log.DebugLevel)
	log.SetFormatter(&chineseTextFormatter{})
}

// chineseTextFormatter 控制台输出：时间、级别为中文标签，消息体由调用方模板决定。
type chineseTextFormatter struct{}

func (f *chineseTextFormatter) Format(entry *log.Entry) ([]byte, error) {
	ts := entry.Time.Format("2006-01-02T15:04:05.000000000Z07:00")
	var lvl string
	switch entry.Level {
	case log.DebugLevel:
		lvl = "调试"
	case log.InfoLevel:
		lvl = "信息"
	case log.WarnLevel:
		lvl = "警告"
	case log.ErrorLevel:
		lvl = "错误"
	case log.FatalLevel:
		lvl = "致命"
	case log.PanicLevel:
		lvl = "异常"
	default:
		lvl = entry.Level.String()
	}
	return []byte(fmt.Sprintf("%s [%s] %s\n", ts, lvl, entry.Message)), nil
}

type Event struct {
	LogLevel LogLevel
	Payload  string
}

func (e *Event) Type() string {
	return e.LogLevel.String()
}

func Infoln(format string, v ...any) {
	event := newLog(INFO, format, v...)
	logCh <- event
	print(event)
}

func Warnln(format string, v ...any) {
	event := newLog(WARNING, format, v...)
	logCh <- event
	print(event)
}

func Errorln(format string, v ...any) {
	event := newLog(ERROR, format, v...)
	logCh <- event
	print(event)
}

func DebugEnabled() bool {
	return Level() <= DEBUG || debugSubCount.Load() > 0
}

func Debugln(format string, v ...any) {
	if !DebugEnabled() {
		return
	}
	event := newLog(DEBUG, format, v...)
	logCh <- event
	print(event)
}

func Fatalln(format string, v ...any) {
	log.Fatalf(format, v...)
}

func Subscribe() observable.Subscription[Event] {
	return SubscribeWithLevel(DEBUG)
}

func SubscribeWithLevel(minLevel LogLevel) observable.Subscription[Event] {
	sub, _ := source.SubscribeFiltered(func(ev Event) bool {
		return ev.LogLevel >= minLevel
	})
	if minLevel <= DEBUG && sub != nil {
		debugSubMu.Lock()
		debugSubLookup[sub] = true
		debugSubCount.Add(1)
		debugSubMu.Unlock()
	}
	return sub
}

// SubscribeDynamic follows global log.Level() without admitting DEBUG events into the
// 200-item subscriber buffer when log.Level() > DEBUG.
func SubscribeDynamic() observable.Subscription[Event] {
	return SubscribeDynamicFiltered(nil)
}

// SubscribeDynamicFiltered subscribes dynamically without flipping DebugEnabled(),
// allowing extra non-debug events matched by extraFilter (e.g. "[APP]" logs).
func SubscribeDynamicFiltered(extraFilter func(Event) bool) observable.Subscription[Event] {
	sub, _ := source.SubscribeFiltered(func(ev Event) bool {
		if ev.LogLevel >= Level() {
			return true
		}
		return extraFilter != nil && extraFilter(ev)
	})
	return sub
}

func UnSubscribe(sub observable.Subscription[Event]) {
	debugSubMu.Lock()
	if debugSubLookup[sub] {
		delete(debugSubLookup, sub)
		debugSubCount.Add(-1)
	}
	debugSubMu.Unlock()
	source.UnSubscribe(sub)
}

func Level() LogLevel {
	return LogLevel(level.Load())
}

func SetLevel(newLevel LogLevel) {
	level.Store(int32(newLevel))
}

func print(data Event) {
	if data.LogLevel < Level() {
		return
	}

	switch data.LogLevel {
	case INFO:
		log.Infoln(data.Payload)
	case WARNING:
		log.Warnln(data.Payload)
	case ERROR:
		log.Errorln(data.Payload)
	case DEBUG:
		log.Debugln(data.Payload)
	}
}

func newLog(logLevel LogLevel, format string, v ...any) Event {
	return Event{
		LogLevel: logLevel,
		Payload:  fmt.Sprintf(format, v...),
	}
}
