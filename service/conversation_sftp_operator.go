package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/internal/monthdelivery"
	"github.com/QuantumNous/new-api/model"
)

const sftpUsage = `Local SFTP operator commands (queue mode, with no active sender):
new-api sftp preview <new-absolute-directory>
new-api sftp import <channel-id> <raw.jsonl[.gz]> [<channel-id> <raw-file> ...]
new-api sftp correct <returned-batch-id> <channel-id> <raw.jsonl[.gz]> [<channel-id> <raw-file> ...]
new-api sftp resolve <unconfirmed-batch-id> <sha256> received|not-received
Never interpret a missing remote file as proof of non-delivery.`

// RunSFTPOperator runs in a separate process, never starts the application
// server, migrates a schema, contacts the recipient or reads the S3 store.
func RunSFTPOperator(args []string, out io.Writer) int {
	valid := len(args) > 0 && ((args[0] == "preview" && len(args) == 2) ||
		(args[0] == "resolve" && len(args) == 4) ||
		(args[0] == "import" && len(args) >= 3 && len(args)%2 == 1) ||
		(args[0] == "correct" && len(args) >= 4 && len(args)%2 == 0))
	if !valid {
		fmt.Fprintln(out, sftpUsage)
		return 2
	}
	cfg, err := monthdelivery.LoadConfig(os.Getenv("CONVERSATION_SFTP_CONFIG"))
	if err != nil || cfg.Mode != "queue" || os.Getenv("LOG_SQL_DSN") == "" {
		fmt.Fprintln(out, "Requires an existing relational log database and SFTP queue configuration.")
		return 2
	}
	*common.LogDir = ""
	common.InitEnv()
	common.IsMasterNode = false
	common.DebugEnabled = false
	if err := model.InitLogDB(); err != nil || !common.ConversationLogStoreConfigured {
		fmt.Fprintln(out, "SFTP queue unavailable.")
		return 1
	}
	db, err := model.LOG_DB.DB()
	if err != nil {
		fmt.Fprintln(out, "SFTP database unavailable.")
		return 1
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	if err := runSFTPOperation(ctx, cfg, args, out); err != nil {
		// Never echo connection errors, local paths or input records.
		fmt.Fprintln(out, "SFTP operation failed. Check queue mode, channel, receipt, file permissions and supplier preflight.")
		return 1
	}
	return 0
}

func runSFTPOperation(ctx context.Context, cfg monthdelivery.Config, args []string, out io.Writer) error {
	if cfg.Mode != "queue" {
		return errors.New("queue mode required")
	}
	var id int64
	if args[0] == "resolve" || args[0] == "correct" {
		var err error
		id, err = strconv.ParseInt(args[1], 10, 64)
		if err != nil || id <= 0 {
			return errors.New("invalid batch ID")
		}
	}
	switch args[0] {
	case "resolve":
		if args[3] != "received" && args[3] != "not-received" {
			return errors.New("explicit receipt required")
		}
		if err := model.ResolveSFTPPublication(ctx, cfg, id, args[2], args[3] == "received"); err != nil {
			return err
		}
		fmt.Fprintf(out, "Batch %d resolved: %s. No connection to SFTP.\n", id, args[3])
	case "import", "correct":
		pairs := args[1:]
		if id > 0 {
			pairs = pairs[1:]
		}
		var sources []model.SFTPSourceFile
		for i := 0; i < len(pairs); i += 2 {
			channel, err := strconv.Atoi(pairs[i])
			if err != nil || channel <= 0 {
				return errors.New("invalid channel ID")
			}
			sources = append(sources, model.SFTPSourceFile{Channel: channel, Path: pairs[i+1]})
		}
		count, err := model.LoadSFTPSource(ctx, cfg, sources, id)
		if err != nil {
			return err
		}
		fmt.Fprintf(out, "Queued %d preflighted records. No connection to SFTP.\n", count)
	case "preview":
		dir := args[1]
		if !filepath.IsAbs(dir) {
			return errors.New("preview requires an absolute path")
		}
		now := time.Now()
		day, err := nextSFTPSource(ctx, cfg.Scope, now, nil)
		if err != nil || day == "" {
			return errors.New("no pending records")
		}
		if err := os.Mkdir(dir, 0700); err != nil {
			return err
		}
		directory := sftpDirectory(day, now)
		a, err := monthdelivery.Build(dir, directory, 300, model.SFTPItems(ctx, model.ConversationSFTPBatch{Scope: cfg.Scope, SourceDay: day}))
		if err != nil {
			_ = os.Remove(dir)
			return err
		}
		defer a.Remove()
		if err := a.File.Close(); err != nil {
			return err
		}
		if err := os.Rename(a.File.Name(), filepath.Join(dir, monthdelivery.PackageName(1))); err != nil {
			return err
		}
		fmt.Fprintf(out, "Local preview only: source=%s date=%s records=%d bytes=%d sha256=%s. No reservation or upload.\n", day, directory, len(a.IDs), a.Size, a.SHA256)
	default:
		return errors.New("unsupported SFTP operation")
	}
	return nil
}
