package sqlfront

import (
	"io"
	"sync"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"github.com/sirupsen/logrus"
)

var routeLogsOnce sync.Once

// routeLibraryLogs sends go-mysql-server's logrus output through zerolog.
// It changes the process-wide logrus logger, which chronomq does not otherwise use.
func routeLibraryLogs() {
	routeLogsOnce.Do(func() {
		logrus.SetOutput(io.Discard)
		logrus.SetLevel(logrus.InfoLevel)
		logrus.AddHook(zerologHook{})
	})
}

type zerologHook struct{}

func (zerologHook) Levels() []logrus.Level { return logrus.AllLevels }

func (zerologHook) Fire(e *logrus.Entry) error {
	lvl := zerolog.DebugLevel
	switch e.Level {
	case logrus.PanicLevel, logrus.FatalLevel, logrus.ErrorLevel:
		lvl = zerolog.ErrorLevel
	case logrus.WarnLevel:
		lvl = zerolog.WarnLevel
	case logrus.InfoLevel:
		// GMS logs every connection and failed query at info; keep those at debug.
		lvl = zerolog.DebugLevel
	}
	ev := log.WithLevel(lvl).Str("component", "sql")
	for k, v := range e.Data {
		if err, ok := v.(error); ok {
			ev = ev.AnErr(k, err)
			continue
		}
		ev = ev.Interface(k, v)
	}
	ev.Msg(e.Message)
	return nil
}
