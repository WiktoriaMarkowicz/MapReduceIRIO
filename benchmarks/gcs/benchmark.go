package main

import (
	"context"
	"encoding/csv"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"time"

	"cloud.google.com/go/storage"
)

type bench struct {
	bucket *storage.BucketHandle
	prefix string
	csv    *csv.Writer
}

type sample struct {
	bytes    int64
	duration time.Duration
	err      error
}

func (b *bench) init() error {
	if err := b.csv.Write([]string{"benchmark", "phase", "repeat", "concurrency", "operations", "bytes", "seconds", "MiB_per_s", "p50_ms", "p95_ms", "p99_ms", "errors"}); err != nil {
		return err
	}
	b.csv.Flush()
	return b.csv.Error()
}

func (b *bench) measure(ctx context.Context, kind, phase string, rep, w, n int, fn func(context.Context, int) (int64, error)) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	samples := make([]sample, n)
	jobs := make(chan int)
	var wg sync.WaitGroup
	start := time.Now()
	for j := 0; j < min(w, n); j++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				t := time.Now()
				nb, err := fn(ctx, i)
				samples[i] = sample{nb, time.Since(t), err}
				if err != nil {
					cancel()
				}
			}
		}()
	}
send:
	for i := 0; i < n; i++ {
		select {
		case jobs <- i:
		case <-ctx.Done():
			break send
		}
	}
	close(jobs)
	wg.Wait()
	elapsed := time.Since(start)
	var total int64
	var times []float64
	var first error
	fail := 0
	for _, s := range samples {
		if s.err != nil {
			fail++
			if first == nil {
				first = s.err
			}
		} else if s.duration > 0 {
			total += s.bytes
			times = append(times, float64(s.duration)/float64(time.Millisecond))
		}
	}
	sort.Float64s(times)
	pct := func(p int) string {
		if len(times) == 0 {
			return ""
		}
		return fmt.Sprintf("%.3f", times[(len(times)*p+99)/100-1])
	}
	row := []string{kind, phase, strconv.Itoa(rep), strconv.Itoa(w), strconv.Itoa(len(times)), strconv.FormatInt(total, 10), fmt.Sprintf("%.6f", elapsed.Seconds()), fmt.Sprintf("%.3f", float64(total)/float64(MiB)/elapsed.Seconds()), pct(50), pct(95), pct(99), strconv.Itoa(fail)}
	if err := b.csv.Write(row); err != nil {
		return err
	}
	b.csv.Flush()
	if err := b.csv.Error(); err != nil {
		return err
	}
	if first != nil {
		return first
	}
	return ctx.Err()
}

func (b *bench) ioCase(ctx context.Context, kind string, size int64, n, w, repeats int) error {
	for r := 1; r <= repeats; r++ {
		base := fmt.Sprintf("%s/%s/%d/%d/%d", b.prefix, kind, size, w, r)
		name := func(i int) string { return fmt.Sprintf("%s/%d", base, i) }
		label := fmt.Sprintf("%s-%dB", kind, size)
		if err := b.measure(ctx, label, "write", r, w, n, func(ctx context.Context, i int) (int64, error) { return size, b.write(ctx, name(i), size) }); err != nil {
			return err
		}
		if err := b.measure(ctx, label, "read", r, w, n, func(ctx context.Context, i int) (int64, error) { return size, b.read(ctx, name(i), size) }); err != nil {
			return err
		}
		for i := 0; i < n; i++ {
			if err := b.bucket.Object(name(i)).Delete(ctx); err != nil {
				return err
			}
		}
	}
	return nil
}
