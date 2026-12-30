package main

import (
	"bytes"
	"context"
	"fmt"
	"io"

	"cloud.google.com/go/storage"
)

var payload = make([]byte, MiB)

func init() {
	for i := range payload {
		payload[i] = byte(i*31 + i/251)
	}
}

func (b *bench) write(ctx context.Context, name string, size int64) error {
	w := b.bucket.Object(name).If(storage.Conditions{DoesNotExist: true}).NewWriter(ctx)
	w.ChunkSize = 8 * int(MiB)
	for size > 0 {
		n := min(size, int64(len(payload)))
		if _, err := io.Copy(w, bytes.NewReader(payload[:n])); err != nil {
			_ = w.Close()
			return err
		}
		size -= n
	}
	return w.Close()
}

func (b *bench) read(ctx context.Context, name string, size int64) error {
	r, err := b.bucket.Object(name).NewReader(ctx)
	if err != nil {
		return err
	}
	n, err := io.Copy(io.Discard, r)
	closeErr := r.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if n != size {
		return fmt.Errorf("%s: got %d bytes, want %d", name, n, size)
	}
	return nil
}

func (b *bench) concatenate(ctx context.Context, dst string, src []string) error {
	w := b.bucket.Object(dst).If(storage.Conditions{DoesNotExist: true}).NewWriter(ctx)
	w.ChunkSize = 8 * int(MiB)
	for _, name := range src {
		r, err := b.bucket.Object(name).NewReader(ctx)
		if err != nil {
			_ = w.Close()
			return err
		}
		_, err = io.Copy(w, r)
		closeErr := r.Close()
		if err != nil {
			_ = w.Close()
			return err
		}
		if closeErr != nil {
			_ = w.Close()
			return closeErr
		}
	}
	return w.Close()
}

func (b *bench) compose(ctx context.Context, dst string, src []string) error {
	for len(src) > 32 {
		var next []string
		for i := 0; i < len(src); i += 32 {
			name := fmt.Sprintf("%s-level-%d-%d", dst, len(src), i)
			if err := b.compose(ctx, name, src[i:min(i+32, len(src))]); err != nil {
				return err
			}
			next = append(next, name)
		}
		src = next
	}
	objs := make([]*storage.ObjectHandle, len(src))
	for i, name := range src {
		objs[i] = b.bucket.Object(name)
	}
	_, err := b.bucket.Object(dst).If(storage.Conditions{DoesNotExist: true}).ComposerFrom(objs...).Run(ctx)
	return err
}
