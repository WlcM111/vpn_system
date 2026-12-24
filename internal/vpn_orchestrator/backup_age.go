package vpn_orchestrator

import (
	"errors"
	"log/slog"
	"os"
	"time"

	commonmetrics "vpn-platform/internal/common/metrics"
)

// ============================================================================
// Контроль резервных копий базы.
//
// Копии делает задание cron на сервере Центра. Сборщик метрик видит их каталог
// (BACKUP_DIR, смонтирован только для чтения) и отдаёт время последней копии —
// по нему срабатывает алерт BackupMissing. Без этой метрики алерт не мог
// сработать никогда: её никто не выставлял.
// ============================================================================

// minBackupSize — файл меньше не считается копией: оборвавшийся pg_dump
// оставляет почти пустой архив со свежей датой.
const minBackupSize = 1 << 20

var errNoBackup = errors.New("no backup files found")

// WithBackupDir включает контроль каталога с копиями; пустая строка — выключен.
func (c *MetricsCollector) WithBackupDir(dir string) *MetricsCollector {
	c.backupDir = dir
	return c
}

// collectBackupAge выставляет время последней копии. Если каталог недоступен
// или пуст, выставляется 0: алерт обязан сработать, а не промолчать.
func (c *MetricsCollector) collectBackupAge() {
	if c.backupDir == "" {
		return
	}
	newest, err := newestBackup(c.backupDir, minBackupSize)
	problem := ""
	if err != nil {
		problem = err.Error()
	}
	if problem != c.backupProblem {
		c.backupProblem = problem
		if problem != "" {
			slog.Warn("[metrics] backup check failed", "dir", c.backupDir, "err", err)
		}
	}
	if err != nil {
		commonmetrics.BackupLastSuccess.WithLabelValues().Set(0)
		return
	}
	commonmetrics.BackupLastSuccess.WithLabelValues().Set(float64(newest.Unix()))
}

// newestBackup возвращает время изменения самого свежего файла не меньше
// minSize байт.
func newestBackup(dir string, minSize int64) (time.Time, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return time.Time{}, err
	}
	var newest time.Time
	for _, e := range entries {
		if !e.Type().IsRegular() {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue // файл удалила ротация, пока читали каталог
		}
		if info.Size() >= minSize && info.ModTime().After(newest) {
			newest = info.ModTime()
		}
	}
	if newest.IsZero() {
		return time.Time{}, errNoBackup
	}
	return newest, nil
}
