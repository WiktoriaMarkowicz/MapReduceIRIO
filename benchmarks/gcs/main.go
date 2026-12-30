package main

import (
	"context"
	"encoding/csv"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"cloud.google.com/go/storage"
)

const MiB int64 = 1 << 20

type config struct {
	bucket, prefix, mode, scale      string
	repeats, maps, reducers, workers int
	timeout                          time.Duration
}

func main() {
	var c config
	flag.StringVar(&c.bucket, "bucket", "", "GCS bucket")
	flag.StringVar(&c.prefix, "prefix", "", "unique run prefix")
	flag.StringVar(&c.mode, "mode", "smoke", "smoke, objects, concurrency, workload, finalize")
	flag.StringVar(&c.scale, "scale", "small", "small, medium, large")
	flag.IntVar(&c.maps, "maps", 0, "override map task count in workload mode")
	flag.IntVar(&c.reducers, "reducers", 0, "override reduce task count in workload mode")
	flag.IntVar(&c.workers, "workers", 0, "override task concurrency in workload mode")
	flag.IntVar(&c.repeats, "repeats", 3, "measured repetitions")
	flag.DurationVar(&c.timeout, "timeout", 45*time.Minute, "overall deadline")
	flag.Parse()
	if c.bucket == "" || c.prefix == "" || c.repeats < 1 || c.repeats > 3 || c.timeout <= 0 {
		log.Fatal("bucket, unique prefix, positive timeout and 1-3 repeats required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
	defer cancel()
	client, err := storage.NewClient(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()
	b := &bench{bucket: client.Bucket(c.bucket), prefix: c.prefix, csv: csv.NewWriter(os.Stdout)}
	if err := b.init(); err != nil {
		log.Fatal(err)
	}
	if err := run(ctx, b, c); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, b *bench, c config) error {
	switch c.mode {
	case "smoke":
		return b.ioCase(ctx, "smoke", MiB, 4, 2, 1)
	case "objects":
		for _, size := range []int64{64 << 10, 256 << 10, MiB, 2 * MiB, 8 * MiB, 32 * MiB, 128 * MiB, 256 * MiB, 1024 * MiB} {
			n := int(128 * MiB / size)
			if n < 4 {
				n = 4
			}
			if n > 512 {
				n = 512
			}
			if err := b.ioCase(ctx, "objects", size, n, 1, c.repeats); err != nil {
				return err
			}
		}
	case "concurrency":
		for _, size := range []int64{2 * MiB, 8 * MiB, 32 * MiB} {
			for _, w := range []int{1, 2, 4, 8, 16, 32, 64} {
				n := int(512 * MiB / size)
				if n < w {
					n = w
				}
				if err := b.ioCase(ctx, "concurrency", size, n, w, c.repeats); err != nil {
					return err
				}
			}
		}
	case "workload":
		s, ok := scales[c.scale]
		if !ok {
			return fmt.Errorf("unknown scale %q", c.scale)
		}
		if c.maps < 0 || c.maps > 800 || c.reducers < 0 || c.reducers > 128 || c.workers < 0 || c.workers > 64 {
			return fmt.Errorf("invalid workload override")
		}
		if c.maps > 0 {
			s.maps = c.maps
		}
		if c.reducers > 0 {
			s.reducers = c.reducers
		}
		if c.workers > 0 {
			s.workers = c.workers
		}
		if split%int64(s.reducers) != 0 {
			return fmt.Errorf("reducers must divide input split size")
		}
		if c.maps != 0 || c.reducers != 0 || c.workers != 0 {
			s.name = fmt.Sprintf("m%d-r%d-w%d", s.maps, s.reducers, s.workers)
		}
		for r := 1; r <= c.repeats; r++ {
			if err := b.workload(ctx, s, r); err != nil {
				return err
			}
		}
	case "finalize":
		s, ok := scales[c.scale]
		if !ok {
			return fmt.Errorf("unknown scale %q", c.scale)
		}
		for r := 1; r <= c.repeats; r++ {
			if err := b.finalizeCase(ctx, s, r); err != nil {
				return err
			}
		}
	default:
		return fmt.Errorf("unknown mode %q", c.mode)
	}
	return nil
}
