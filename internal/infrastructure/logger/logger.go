package logger

import (
	stdlog "log"
	"os"

	"go.uber.org/zap"
)

var Log *zap.Logger

// 包初始化时创建 logger，保证任何 main 里调用 Log 都不会是 nil
func init() {
	if os.Getenv("GIN_MODE") == "release" {
		Log = zap.Must(zap.NewProduction())
		return
	}
	Log = zap.Must(zap.NewDevelopment())
}

// 把内存缓冲区里还没落盘的日志强制写入磁盘
func Sync() {
	if Log != nil {
		_ = Log.Sync()
	}
}

func Info(msg string, fields ...zap.Field) {
	if Log != nil {
		Log.Info(msg, fields...)
	}
}

func Warn(msg string, fields ...zap.Field) {
	if Log != nil {
		Log.Warn(msg, fields...)
	}
}

func Error(msg string, fields ...zap.Field) {
	if Log != nil {
		Log.Error(msg, fields...)
	}
}

func Fatal(msg string, fields ...zap.Field) {
	if Log != nil {
		Log.Fatal(msg, fields...)
	}
	// 兜底：logger 为 nil 时也要能打印并退出
	stdlog.Fatalf("%s %v", msg, fields)
}
