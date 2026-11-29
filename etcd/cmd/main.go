// append-etcd serves etcd v3 using the replicated append API as stable storage.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"go.etcd.io/etcd/server/v3/embed"
	"go.etcd.io/etcd/server/v3/etcdmain"
	"go.etcd.io/etcd/server/v3/storage/appendwal"
)

func run(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("append-etcd", flag.ContinueOnError)
	endpoint := fs.String("endpoint", os.Getenv("S3_APPEND_ENDPOINT"), "s3-append API origin")
	name := fs.String("journal", "", "persistent s3-append journal name for this member")
	create := fs.Bool("create", false, "exclusively create a new member journal")
	allowHTTP := fs.Bool("allow-http", false, "enable HTTP for a local append endpoint")
	cache := fs.String("cache-dir", "", "parent of the private replay directory (default system temp)")
	fs.Usage = func() {
		fmt.Fprintln(fs.Output(), "Usage: append-etcd --endpoint ORIGIN --journal NAME [--create] [-- ETCD_FLAGS...]")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	cfg, err := etcdmain.MemberConfig(fs.Args())
	if err != nil {
		return err
	}
	dir, err := os.MkdirTemp(*cache, "append-etcd-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	cfg.Dir, cfg.WalDir = dir, ""
	cfg.Journal, err = appendwal.Open(ctx, *endpoint, os.Getenv("APPEND_BEARER_TOKEN"), *name, dir, *create, *allowHTTP)
	if err != nil {
		return fmt.Errorf("opening member journal: %w", err)
	}
	member, err := embed.StartEtcd(cfg)
	if err != nil {
		return err
	}
	defer member.Close()
	select {
	case <-ctx.Done():
		return nil
	case <-member.Server.StopNotify():
		return nil
	case err := <-member.Err():
		return err
	}
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		if err == flag.ErrHelp {
			return
		}
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
