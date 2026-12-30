package main

import (
	"context"
	"fmt"
)

type scale struct {
	name                    string
	maps, reducers, workers int
}

var scales = map[string]scale{"small": {"small", 8, 4, 4}, "medium": {"medium", 80, 16, 16}, "large": {"large", 800, 64, 32}}

const split = 128 * MiB

func (s scale) outputSize() int64 { return int64(s.maps) * split / 10 / int64(s.reducers) }

func (b *bench) workload(ctx context.Context, s scale, r int) error {
	base := fmt.Sprintf("%s/workload/%s/%d", b.prefix, s.name, r)
	input := func(i int) string { return fmt.Sprintf("%s/input/%d", base, i) }
	part := func(i, j int) string { return fmt.Sprintf("%s/map/%d/%d", base, i, j) }
	out := func(j int) string { return fmt.Sprintf("%s/reduce/%d", base, j) }
	psize := split / int64(s.reducers)
	if err := b.measure(ctx, s.name, "stage", r, s.workers, s.maps, func(ctx context.Context, i int) (int64, error) { return split, b.write(ctx, input(i), split) }); err != nil {
		return err
	}
	if err := b.measure(ctx, s.name, "map", r, s.workers, s.maps, func(ctx context.Context, i int) (int64, error) {
		if err := b.read(ctx, input(i), split); err != nil {
			return 0, err
		}
		for j := 0; j < s.reducers; j++ {
			if err := b.write(ctx, part(i, j), psize); err != nil {
				return 0, err
			}
		}
		return 2 * split, nil
	}); err != nil {
		return err
	}
	if err := b.measure(ctx, s.name, "shuffle", r, s.workers, s.reducers, func(ctx context.Context, j int) (int64, error) {
		for i := 0; i < s.maps; i++ {
			if err := b.read(ctx, part(i, j), psize); err != nil {
				return 0, err
			}
		}
		return int64(s.maps) * psize, nil
	}); err != nil {
		return err
	}
	if err := b.measure(ctx, s.name, "reduce-write", r, s.workers, s.reducers, func(ctx context.Context, j int) (int64, error) {
		return s.outputSize(), b.write(ctx, out(j), s.outputSize())
	}); err != nil {
		return err
	}
	src := make([]string, s.reducers)
	for j := range src {
		src[j] = out(j)
	}
	return b.compareFinal(ctx, s, r, base, src)
}

func (b *bench) finalizeCase(ctx context.Context, s scale, r int) error {
	base := fmt.Sprintf("%s/finalize/%s/%d", b.prefix, s.name, r)
	src := make([]string, s.reducers)
	for j := range src {
		src[j] = fmt.Sprintf("%s/reduce/%d", base, j)
	}
	if err := b.measure(ctx, s.name, "stage-output", r, s.workers, s.reducers, func(ctx context.Context, j int) (int64, error) {
		return s.outputSize(), b.write(ctx, src[j], s.outputSize())
	}); err != nil {
		return err
	}
	return b.compareFinal(ctx, s, r, base, src)
}

func (b *bench) compareFinal(ctx context.Context, s scale, r int, base string, src []string) error {
	size := s.outputSize() * int64(s.reducers)
	stream := func() error {
		return b.measure(ctx, s.name, "stream-finalize", r, 1, 1, func(ctx context.Context, _ int) (int64, error) {
			return 2 * size, b.concatenate(ctx, base+"/stream", src)
		})
	}
	compose := func() error {
		return b.measure(ctx, s.name, "compose-finalize", r, 1, 1, func(ctx context.Context, _ int) (int64, error) { return 0, b.compose(ctx, base+"/compose", src) })
	}
	if r%2 == 0 {
		if err := compose(); err != nil {
			return err
		}
		if err := stream(); err != nil {
			return err
		}
	} else {
		if err := stream(); err != nil {
			return err
		}
		if err := compose(); err != nil {
			return err
		}
	}
	for _, name := range []string{base + "/stream", base + "/compose"} {
		a, err := b.bucket.Object(name).Attrs(ctx)
		if err != nil {
			return err
		}
		if a.Size != size {
			return fmt.Errorf("%s: size mismatch", name)
		}
	}
	return nil
}
