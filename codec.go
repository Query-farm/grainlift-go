// Copyright (c) 2026 Query Farm LLC
// SPDX-License-Identifier: Apache-2.0
package grainlift

import (
	"bytes"
	"context"
	"github.com/Query-farm/vgi-rpc-go/vgirpc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"reflect"
	"sync"
)

// Named records use raw, uncompressed Arrow IPC. The transport owns compression.
// This strict decoder compensates for the upstream codec accepting partial
// nested records: exact schemas, one row, required values and full consumption.
func decodeRecord[T any](raw []byte) (value T, err error) {
	defer func() {
		if recover() != nil {
			err = failure("invalid_arguments", "Invalid typed control allocation")
		}
	}()
	bad := failure("invalid_arguments", "Invalid typed control record")
	if len(raw) > 2<<20 || !bytes.HasSuffix(raw, []byte{255, 255, 255, 255, 0, 0, 0, 0}) {
		return value, bad
	}
	source := bytes.NewReader(raw)
	r, e := ipc.NewReader(source, ipc.WithAllocator(&boundedAllocator{limit: 4 << 20}))
	if e != nil {
		return value, bad
	}
	defer r.Release()
	expected := any(value).(vgirpc.ArrowSerializable).ArrowSchema()
	if !r.Schema().Equal(expected) || !r.Schema().Metadata().Equal(expected.Metadata()) || !r.Next() {
		return value, bad
	}
	b := r.RecordBatch()
	if b.NumRows() != 1 {
		return value, bad
	}
	dst := reflect.ValueOf(&value).Elem()
	for i, f := range expected.Fields() {
		if e := decodeField(dst.Field(i), b.Column(i), 0, f.Nullable); e != nil {
			return value, bad
		}
	}
	if r.Next() || r.Err() != nil || source.Len() != 0 {
		return value, bad
	}
	return value, nil
}
func decodeField(dst reflect.Value, a arrow.Array, i int, nullable bool) error {
	if a.IsNull(i) {
		if !nullable {
			return failure("invalid_arguments", "Null required value")
		}
		return nil
	}
	if dst.Kind() == reflect.Pointer {
		dst.Set(reflect.New(dst.Type().Elem()))
		dst = dst.Elem()
	}
	switch x := a.(type) {
	case *array.String:
		dst.SetString(x.Value(i))
	case *array.Binary:
		dst.SetBytes(append([]byte{}, x.Value(i)...))
	case *array.Int64:
		dst.SetInt(x.Value(i))
	case *array.Float64:
		dst.SetFloat(x.Value(i))
	case *array.Boolean:
		dst.SetBool(x.Value(i))
	case *array.List:
		start, end := x.ValueOffsets(i)
		v := reflect.MakeSlice(dst.Type(), int(end-start), int(end-start))
		for j := start; j < end; j++ {
			if e := decodeField(v.Index(int(j-start)), x.ListValues(), int(j), false); e != nil {
				return e
			}
		}
		dst.Set(v)
	case *array.Struct:
		fields := x.DataType().(*arrow.StructType).Fields()
		for n, f := range fields {
			if e := decodeField(dst.Field(n), x.Field(n), i, f.Nullable); e != nil {
				return e
			}
		}
	default:
		return failure("invalid_arguments", "Invalid control type")
	}
	return nil
}

// namedUnary registers a method whose parameters are one named control record.
// VGI-RPC unwraps the record (one complete IPC batch, one row, exact schema)
// before the handler runs.
func namedUnary[P any, R any](server *vgirpc.Server, name string, handler func(context.Context, *vgirpc.CallContext, requestParams[P]) (R, error)) {
	vgirpc.Unary(server, name, func(ctx context.Context, call *vgirpc.CallContext, p P) (R, error) {
		return handler(ctx, call, requestParams[P]{p})
	})
}

// rawCleanup names the handle a raw-stream dispatch releases when it ends.
type rawCleanup struct{ method, sessionID, id string }

// noteRawCleanup records, on a raw stream connection, the result or statement
// whose stream state is released when the current dispatch ends. Dispatch
// hooks see only the request's shape, so the handler supplies the handles.
func noteRawCleanup(ctx context.Context, method, sessionID, id string) {
	if raw, ok := ctx.Value(rawConnectionKey{}).(*rawConnection); ok {
		raw.mu.Lock()
		raw.cleanup = &rawCleanup{method, sessionID, id}
		raw.mu.Unlock()
	}
}

type dispatchHook struct{}

func (dispatchHook) OnDispatchStart(ctx context.Context, _ vgirpc.DispatchInfo) (context.Context, vgirpc.HookToken) {
	if raw, ok := ctx.Value(rawConnectionKey{}).(*rawConnection); ok {
		raw.begin()
	}
	return ctx, nil
}
func (dispatchHook) OnDispatchEnd(ctx context.Context, _ vgirpc.HookToken, info vgirpc.DispatchInfo, _ *vgirpc.CallStatistics, _ error) {
	raw, ok := ctx.Value(rawConnectionKey{}).(*rawConnection)
	if !ok {
		return
	}
	defer raw.reset()
	raw.mu.Lock()
	c := raw.cleanup
	raw.cleanup = nil
	raw.mu.Unlock()
	if c == nil || c.method != info.Method {
		return
	}
	service, ok := info.Implementation.(*Service)
	if !ok {
		return
	}
	call := &vgirpc.CallContext{Auth: raw.auth, Implementation: service}
	ss, unlock, e := service.acquire(context.Background(), call, c.sessionID)
	if e != nil {
		return
	}
	defer unlock()
	if c.method == "read_result" {
		service.closeResult(ss, c.id)
	} else if st := ss.statements[c.id]; st != nil && st.binding != nil && !st.binding.finished {
		clearBinding(st)
	}
}

// boundedAllocator limits Arrow-owned allocations before allocating. Arrow's
// Go runtime metadata allocations still require process-level memory isolation.
type boundedAllocator struct {
	mu          sync.Mutex
	used, limit int
}

func (a *boundedAllocator) Allocate(n int) []byte {
	a.mu.Lock()
	defer a.mu.Unlock()
	if n < 0 || n > a.limit-a.used {
		panic("Arrow allocation limit")
	}
	a.used += n
	return memory.DefaultAllocator.Allocate(n)
}
func (a *boundedAllocator) Reallocate(n int, b []byte) []byte {
	a.mu.Lock()
	defer a.mu.Unlock()
	delta := n - len(b)
	if n < 0 || delta > a.limit-a.used {
		panic("Arrow allocation limit")
	}
	a.used += delta
	return memory.DefaultAllocator.Reallocate(n, b)
}
func (a *boundedAllocator) Free(b []byte) {
	a.mu.Lock()
	a.used -= len(b)
	a.mu.Unlock()
	memory.DefaultAllocator.Free(b)
}
