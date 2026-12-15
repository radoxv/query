// Module arrowstream implements the Apache Arrow C Stream Interface
// (struct ArrowArrayStream) over query.PullCursor, query.SourceRef, and
// query.columnar.Batch with independent ref-counted array lifetimes,
// NUL-terminated get_last_error messages, release == NULL on EOF, and
// strictly idempotent teardown under both default GC and -gc none.
module arrowstream

import base.context as bctx
import base.errors
import codec.schema
import query
import query.columnar

#include "@DIR/arrow_stream_abi.h"

// Local stable error codes for module query.arrowstream (72200..72299).
pub const err_invalid_config = 72201
pub const err_uninitialized = 72202
pub const err_stream_abi = 72203
pub const err_stream_released = 72204
pub const err_stream_failed = 72205
pub const err_limit_exceeded = 72206
pub const err_closed = 72207

const errno_eio = i32(5)
const errno_einval = i32(22)

pub struct C.ArrowArrayStream {
pub mut:
	private_data voidptr = unsafe { nil }
}

type QueryArrowStreamGetSchemaFn = fn (s &C.ArrowArrayStream, out &C.ArrowSchema) i32

type QueryArrowStreamGetNextFn = fn (s &C.ArrowArrayStream, out &C.ArrowArray) i32

type QueryArrowStreamGetLastErrorFn = fn (s &C.ArrowArrayStream) &char

type QueryArrowStreamReleaseFn = fn (s &C.ArrowArrayStream)

fn C.query_arrow_stream_is_nil(s &C.ArrowArrayStream) i32
fn C.query_arrow_stream_is_released(s &C.ArrowArrayStream) i32
fn C.query_arrow_stream_has_callbacks(s &C.ArrowArrayStream) i32
fn C.query_arrow_stream_set_callbacks(s &C.ArrowArrayStream, get_schema QueryArrowStreamGetSchemaFn, get_next QueryArrowStreamGetNextFn, get_last_error QueryArrowStreamGetLastErrorFn, release QueryArrowStreamReleaseFn, private_data voidptr)
fn C.query_arrow_stream_clear_release(s &C.ArrowArrayStream)
fn C.query_arrow_stream_release(s &C.ArrowArrayStream)
fn C.query_arrow_stream_move(dst &C.ArrowArrayStream, src &C.ArrowArrayStream)
fn C.query_arrow_stream_zero_schema(out &C.ArrowSchema)
fn C.query_arrow_stream_zero_array(out &C.ArrowArray)
fn C.query_arrow_stream_schema_is_released(s &C.ArrowSchema) i32
fn C.query_arrow_stream_array_is_released(a &C.ArrowArray) i32
fn C.query_arrow_stream_call_get_schema(s &C.ArrowArrayStream, out &C.ArrowSchema) i32
fn C.query_arrow_stream_call_get_next(s &C.ArrowArrayStream, out &C.ArrowArray) i32
fn C.query_arrow_stream_call_get_last_error(s &C.ArrowArrayStream) &char
fn C.query_arrow_stream_alloc() &C.ArrowArrayStream
fn C.query_arrow_stream_alloc_block(sz uint) voidptr
fn C.query_arrow_stream_free(ptr voidptr)
fn C.query_arrow_stream_alloc_cstr(src &char, len i64) &char
fn C.query_arrow_stream_cstr_len(s &char) i64
fn C.query_arrow_stream_move_schema(dst &C.ArrowSchema, src &C.ArrowSchema)

enum ExportedStreamKind {
	pull_cursor
	retained_batches
}

struct ExportedStreamState {
mut:
	kind      ExportedStreamKind
	sch       schema.Schema
	cursor    query.PullCursor
	batches   []columnar.Batch
	batch_idx int
	last_err  &char = unsafe { nil }
	eof       bool
	failed    bool
	released  bool
}

fn clone_schema_local(s &schema.Schema) !schema.Schema {
	if s == unsafe { nil } || !s.is_valid() {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid schema')
	}
	n := s.field_count()
	mut max_name_len := s.name().len
	if max_name_len < 1 {
		max_name_len = 1
	}
	mut specs := []schema.FieldSpec{cap: n}
	defer {
		unsafe { specs.free() }
	}
	for i := 0; i < n; i++ {
		fv := s.field_at(i) or {
			errors.destroy_error(err)
			return errors.new_literal(err_invalid_config, .invalid_input, 'schema field lookup failed')
		}
		if fv.name.len > max_name_len {
			max_name_len = fv.name.len
		}
		specs << schema.FieldSpec{
			id:          fv.id
			name:        fv.name
			kind:        fv.kind
			requirement: fv.requirement
			default_val: fv.default_val
			max_bytes:   fv.max_bytes
		}
	}
	max_f := if n > 0 { n } else { 1 }
	return schema.new_schema(s.name(), s.version(), specs, schema.SchemaLimits{
		max_fields:     max_f
		max_name_bytes: max_name_len
	}) or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'schema clone failed')
	}
}

fn stream_set_last_error(mut st ExportedStreamState, msg string) {
	if st.last_err != unsafe { nil } {
		unsafe { C.query_arrow_stream_free(voidptr(st.last_err)) }
		st.last_err = unsafe { nil }
	}
	if msg != '' {
		// Copy into a NUL-terminated C buffer (rejecting interior NULs by truncating safely at first NUL).
		mut safe_len := 0
		for safe_len < msg.len && msg[safe_len] != 0 {
			safe_len++
		}
		st.last_err = C.query_arrow_stream_alloc_cstr(&char(msg.str), i64(safe_len))
	} else {
		st.last_err = C.query_arrow_stream_alloc_cstr(&char(c'arrow stream error'), 18)
	}
}

fn stream_clear_last_error(mut st ExportedStreamState) {
	if st.last_err != unsafe { nil } {
		unsafe { C.query_arrow_stream_free(voidptr(st.last_err)) }
		st.last_err = unsafe { nil }
	}
}

fn exported_stream_get_schema(s &C.ArrowArrayStream, out &C.ArrowSchema) i32 {
	if C.query_arrow_stream_is_released(s) != 0 || out == unsafe { nil } {
		return errno_einval
	}
	mut mout := unsafe { out }
	C.query_arrow_stream_zero_schema(mout)
	if s.private_data == unsafe { nil } {
		return errno_einval
	}
	mut st := unsafe { &ExportedStreamState(s.private_data) }
	if st.released {
		return errno_einval
	}
	stream_clear_last_error(mut st)
	columnar.export_arrow_schema_into(&st.sch, mut mout) or {
		stream_set_last_error(mut st, err.msg())
		errors.destroy_error(err)
		C.query_arrow_stream_zero_schema(mout)
		return errno_eio
	}
	return i32(0)
}

fn exported_stream_get_next(s &C.ArrowArrayStream, out &C.ArrowArray) i32 {
	if C.query_arrow_stream_is_released(s) != 0 || out == unsafe { nil } {
		return errno_einval
	}
	mut mout := unsafe { out }
	C.query_arrow_stream_zero_array(mout)
	if s.private_data == unsafe { nil } {
		return errno_einval
	}
	mut st := unsafe { &ExportedStreamState(s.private_data) }
	if st.released {
		return errno_einval
	}
	if st.failed {
		return errno_eio
	}
	stream_clear_last_error(mut st)
	if st.eof {
		return i32(0)
	}

	mut has_batch := false
	mut batch := columnar.Batch{}
	if st.kind == .pull_cursor {
		mut bg := bctx.background()
		pb := st.cursor.next(mut bg) or {
			bg.destroy()
			stream_set_last_error(mut st, err.msg())
			errors.destroy_error(err)
			st.cursor.destroy()
			st.failed = true
			return errno_eio
		}
		bg.destroy()
		has_batch = pb.has_batch
		batch = pb.batch
	} else {
		if st.batch_idx < st.batches.len {
			batch = st.batches[st.batch_idx].slice(0, st.batches[st.batch_idx].row_count()) or {
				stream_set_last_error(mut st, err.msg())
				errors.destroy_error(err)
				st.failed = true
				return errno_eio
			}
			st.batch_idx++
			has_batch = true
		}
	}

	if !has_batch {
		st.eof = true
		C.query_arrow_stream_zero_array(mout)
		return i32(0)
	}

	columnar.export_arrow_array_into(&batch, mut mout) or {
		batch.destroy()
		stream_set_last_error(mut st, err.msg())
		errors.destroy_error(err)
		st.cursor.destroy()
		st.failed = true
		C.query_arrow_stream_zero_array(mout)
		return errno_eio
	}
	// Release temporary Batch handle; exported ArrowArray holds independent atomic ColBlock refcounts.
	batch.destroy()
	return i32(0)
}

fn exported_stream_get_last_error(s &C.ArrowArrayStream) &char {
	if C.query_arrow_stream_is_released(s) != 0 || s.private_data == unsafe { nil } {
		return unsafe { nil }
	}
	st := unsafe { &ExportedStreamState(s.private_data) }
	if st.released {
		return unsafe { nil }
	}
	return st.last_err
}

fn exported_stream_release(s &C.ArrowArrayStream) {
	if C.query_arrow_stream_is_released(s) != 0 {
		return
	}
	mut ms := unsafe { s }
	if ms.private_data != unsafe { nil } {
		mut st := unsafe { &ExportedStreamState(ms.private_data) }
		if !st.released {
			st.released = true
			st.cursor.destroy()
			for i in 0 .. st.batches.len {
				st.batches[i].destroy()
			}
			if st.batches.cap > 0 {
				unsafe { (&array(&st.batches)).free() }
			}
			st.batches = []columnar.Batch{}
			st.sch.destroy()
			stream_clear_last_error(mut st)
		}
		unsafe { C.query_arrow_stream_free(voidptr(st)) }
	}
	C.query_arrow_stream_clear_release(ms)
}

// ArrowStreamExport owns a live Apache Arrow C Stream Interface (ArrowArrayStream)
// allocated on the C heap. Call release() or destroy() idempotently under -gc none.
pub struct ArrowStreamExport {
mut:
	c_stream    &C.ArrowArrayStream = unsafe { nil }
	initialized bool
}

// export_pull_cursor moves ownership of cur into an exported ArrowArrayStream.
// On error, cur is left untouched; on success, cur is zeroed and owned by the stream.
pub fn export_pull_cursor(mut cur query.PullCursor) !ArrowStreamExport {
	if cur.is_closed() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'pull cursor is closed or uninitialized')
	}
	mut sch := cur.output_schema() or {
		errors.destroy_error(err)
		return errors.new_literal(err_uninitialized, .invalid_input, 'failed to read pull cursor schema')
	}
	mut ok := false
	defer {
		if !ok {
			sch.destroy()
		}
	}
	raw_st := unsafe { C.query_arrow_stream_alloc_block(uint(sizeof(ExportedStreamState))) }
	if raw_st == unsafe { nil } {
		return errors.new_literal(err_limit_exceeded, .unavailable, 'arrow stream state allocation failed')
	}
	mut cs := C.query_arrow_stream_alloc()
	if cs == unsafe { nil } {
		unsafe { C.query_arrow_stream_free(raw_st) }
		return errors.new_literal(err_limit_exceeded, .unavailable, 'arrow stream struct allocation failed')
	}
	mut st := unsafe { &ExportedStreamState(raw_st) }
	st.kind = .pull_cursor
	st.sch = sch
	st.cursor = cur
	cur = query.PullCursor{}
	C.query_arrow_stream_set_callbacks(cs, exported_stream_get_schema, exported_stream_get_next,
		exported_stream_get_last_error, exported_stream_release, raw_st)
	ok = true
	return ArrowStreamExport{
		c_stream:    cs
		initialized: true
	}
}

// export_source exports a query.SourceRef and its declared schema as an ArrowArrayStream.
// Error-atomic: on error, src is neither pulled nor closed (caller retains src).
// On success, the exported stream owns src and invokes src.close_fn exactly once on EOF/error/release.
pub fn export_source(s &schema.Schema, src query.SourceRef) !ArrowStreamExport {
	if s == unsafe { nil } || !s.is_valid() {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid schema')
	}
	if !src.is_valid() {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid SourceRef')
	}
	// Pre-allocate all fallible state BEFORE calling open_pull so src is never
	// partially consumed on any failure path.
	mut sch_copy := clone_schema_local(s)!
	mut ok := false
	defer {
		if !ok {
			sch_copy.destroy()
		}
	}
	raw_st := unsafe { C.query_arrow_stream_alloc_block(uint(sizeof(ExportedStreamState))) }
	if raw_st == unsafe { nil } {
		return errors.new_literal(err_limit_exceeded, .unavailable, 'arrow stream state allocation failed')
	}
	defer {
		if !ok {
			unsafe { C.query_arrow_stream_free(raw_st) }
		}
	}
	mut cs := C.query_arrow_stream_alloc()
	if cs == unsafe { nil } {
		return errors.new_literal(err_limit_exceeded, .unavailable, 'arrow stream struct allocation failed')
	}
	defer {
		if !ok {
			unsafe { C.query_arrow_stream_free(voidptr(cs)) }
		}
	}
	raw_plan := unsafe { C.query_arrow_stream_alloc_block(uint(sizeof(query.Plan))) }
	if raw_plan == unsafe { nil } {
		return errors.new_literal(err_limit_exceeded, .unavailable, 'plan slot allocation failed')
	}
	mut plan := unsafe { &query.Plan(raw_plan) }
	unsafe {
		*plan = query.scan_schema(s, query.PlanConfig{
			max_nodes:      4
			max_expr_nodes: 4
			semantics:      query.PlanSemantics{
				nan_policy:      .ieee_754
				overflow_policy: .checked_error
			}
		}) or {
			C.query_arrow_stream_free(raw_plan)
			errors.destroy_error(err)
			return errors.new_literal(err_invalid_config, .invalid_input, 'failed to build stream plan')
		}
	}
	defer {
		plan.destroy()
		unsafe { C.query_arrow_stream_free(raw_plan) }
	}
	mut bg := bctx.background()
	mut cur := plan.open_pull(mut bg, src, query.ExecConfig{
		batch_size:          max_i32
		memory_budget_bytes: 1 << 30
		spill_policy:        .forbid_spill
	}) or {
		bg.destroy()
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'failed to open pull cursor for source')
	}
	bg.destroy()
	mut st := unsafe { &ExportedStreamState(raw_st) }
	st.kind = .pull_cursor
	st.sch = sch_copy
	st.cursor = cur
	C.query_arrow_stream_set_callbacks(cs, exported_stream_get_schema, exported_stream_get_next,
		exported_stream_get_last_error, exported_stream_release, raw_st)
	ok = true
	return ArrowStreamExport{
		c_stream:    cs
		initialized: true
	}
}

// export_batches exports a list of equal-schema columnar.Batch handles as a zero-copy
// ref-counted ArrowArrayStream (safe even if caller destroys input batches immediately).
pub fn export_batches(s &schema.Schema, batches []&columnar.Batch) !ArrowStreamExport {
	if s == unsafe { nil } || !s.is_valid() {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid schema')
	}
	fp_expected := s.fingerprint() or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid schema fingerprint')
	}
	for i in 0 .. batches.len {
		if batches[i] == unsafe { nil } || !batches[i].is_valid() {
			return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch in export_batches')
		}
		fp := batches[i].schema_fingerprint() or {
			errors.destroy_error(err)
			return errors.new_literal(err_uninitialized, .invalid_input, 'batch fingerprint failed')
		}
		if fp != fp_expected {
			return errors.new_literal(err_stream_abi, .conflict, 'batch schema mismatch in export_batches')
		}
	}
	mut sch := clone_schema_local(s)!
	mut retained := []columnar.Batch{cap: batches.len}
	mut ok := false
	defer {
		if !ok {
			sch.destroy()
			for i in 0 .. retained.len {
				retained[i].destroy()
			}
			if retained.cap > 0 {
				unsafe { (&array(&retained)).free() }
			}
		}
	}
	for i in 0 .. batches.len {
		sl := batches[i].slice(0, batches[i].row_count()) or {
			errors.destroy_error(err)
			return errors.new_literal(err_limit_exceeded, .unavailable, 'batch slice failed')
		}
		retained << sl
	}
	raw_st := unsafe { C.query_arrow_stream_alloc_block(uint(sizeof(ExportedStreamState))) }
	if raw_st == unsafe { nil } {
		return errors.new_literal(err_limit_exceeded, .unavailable, 'arrow stream state allocation failed')
	}
	mut cs := C.query_arrow_stream_alloc()
	if cs == unsafe { nil } {
		unsafe { C.query_arrow_stream_free(raw_st) }
		return errors.new_literal(err_limit_exceeded, .unavailable, 'arrow stream struct allocation failed')
	}
	mut st := unsafe { &ExportedStreamState(raw_st) }
	st.kind = .retained_batches
	st.sch = sch
	st.batches = retained
	C.query_arrow_stream_set_callbacks(cs, exported_stream_get_schema, exported_stream_get_next,
		exported_stream_get_last_error, exported_stream_release, raw_st)
	ok = true
	return ArrowStreamExport{
		c_stream:    cs
		initialized: true
	}
}

// adopt_raw_arrow_stream moves a caller-owned foreign ArrowArrayStream into an
// ArrowStreamExport wrapper (clearing s.release on success; untouched on error).
pub fn adopt_raw_arrow_stream(mut s &C.ArrowArrayStream) !ArrowStreamExport {
	if C.query_arrow_stream_is_nil(s) != 0 {
		return errors.new_literal(err_stream_abi, .corrupt, 'nil arrow stream')
	}
	if C.query_arrow_stream_is_released(s) != 0 {
		return errors.new_literal(err_stream_released, .closed, 'released arrow stream')
	}
	if C.query_arrow_stream_has_callbacks(s) == 0 {
		return errors.new_literal(err_stream_abi, .corrupt, 'arrow stream missing required callbacks')
	}
	mut cs := C.query_arrow_stream_alloc()
	if cs == unsafe { nil } {
		return errors.new_literal(err_limit_exceeded, .unavailable, 'arrow stream allocation failed')
	}
	C.query_arrow_stream_move(cs, s)
	return ArrowStreamExport{
		c_stream:    cs
		initialized: true
	}
}

// is_released reports whether e's ArrowArrayStream has been released (or e is uninitialized).
pub fn (e &ArrowStreamExport) is_released() bool {
	return !e.initialized || e.c_stream == unsafe { nil }
		|| C.query_arrow_stream_is_released(e.c_stream) != 0
}

// is_valid reports whether e holds a live, unreleased ArrowArrayStream.
pub fn (e &ArrowStreamExport) is_valid() bool {
	return e.initialized && !e.is_released()
}

// raw_stream returns a borrowed pointer to the live C.ArrowArrayStream.
pub fn (mut e ArrowStreamExport) raw_stream() !&C.ArrowArrayStream {
	if e.is_released() {
		return errors.new_literal(err_stream_released, .closed, 'arrow stream released')
	}
	return e.c_stream
}

// release invokes any non-NULL release callback on ArrowArrayStream idempotently
// and frees wrapper storage.
pub fn (mut e ArrowStreamExport) release() {
	if e.c_stream != unsafe { nil } {
		C.query_arrow_stream_release(e.c_stream)
		unsafe { C.query_arrow_stream_free(voidptr(e.c_stream)) }
		e.c_stream = unsafe { nil }
	}
	e.initialized = false
}

// destroy is an idempotent alias for release().
pub fn (mut e ArrowStreamExport) destroy() {
	e.release()
}

// --- Consumer side: ArrowStreamReader ---

struct ArrowStreamReaderState {
mut:
	c_stream C.ArrowArrayStream
	c_schema C.ArrowSchema
	sch      schema.Schema
	cfg      columnar.ArrowImportConfig
	last_err &char = unsafe { nil }
	eos      bool
	failed   bool
	closed   bool
}

// ArrowStreamReader consumes an Apache Arrow C Stream Interface (ArrowArrayStream)
// into validated columnar.Batch values with independent lifetimes.
// Single owner; under -gc none, destroy() MUST be called (idempotently) to release
// both the underlying Arrow stream/schema and the internal reader state slot.
pub struct ArrowStreamReader {
mut:
	state &ArrowStreamReaderState = unsafe { nil }
}

fn reader_capture_last_error(mut st ArrowStreamReaderState) {
	if st.last_err != unsafe { nil } {
		unsafe { C.query_arrow_stream_free(voidptr(st.last_err)) }
		st.last_err = unsafe { nil }
	}
	c_msg := C.query_arrow_stream_call_get_last_error(&st.c_stream)
	if c_msg != unsafe { nil } {
		n := C.query_arrow_stream_cstr_len(c_msg)
		if n > 0 {
			cap_n := if n > 1024 { i64(1024) } else { n }
			st.last_err = C.query_arrow_stream_alloc_cstr(c_msg, cap_n)
		}
	}
}

fn reader_release_stream_once(mut st ArrowStreamReaderState) {
	if C.query_arrow_stream_is_released(&st.c_stream) == 0 {
		C.query_arrow_stream_release(&st.c_stream)
	}
}

fn destroy_reader_state(mut st ArrowStreamReaderState) {
	reader_release_stream_once(mut st)
	if C.query_arrow_stream_schema_is_released(&st.c_schema) == 0 {
		mut s_ptr := &st.c_schema
		columnar.release_arrow_schema(mut s_ptr)
	}
	st.sch.destroy()
	if st.last_err != unsafe { nil } {
		unsafe { C.query_arrow_stream_free(voidptr(st.last_err)) }
		st.last_err = unsafe { nil }
	}
	st.closed = true
}

fn check_stream_ctx(ctx &bctx.Context) ! {
	if ctx == unsafe { nil } || !ctx.is_initialized() {
		return errors.new_literal(query.err_invalid_context, .invalid_input, 'uninitialized context')
	}
	ctx.check() or {
		code := errors.code_of(err)
		errors.destroy_error(err)
		if code == bctx.err_canceled {
			return errors.new_literal(query.err_canceled, .canceled, 'context canceled')
		}
		if code == bctx.err_deadline_exceeded {
			return errors.new_literal(query.err_deadline_exceeded, .timeout, 'context deadline exceeded')
		}
		return errors.new_literal(query.err_invalid_context, .invalid_input, 'context check failed')
	}
}

// import_arrow_stream validates an ArrowArrayStream, calls get_schema once, and takes
// ownership of s on success (clearing s.release). On error, s is untouched and unreleased.
// Precondition: foreign ArrowArrayStream and its emitted buffers are trusted, live in-process allocations.
pub fn import_arrow_stream(mut s &C.ArrowArrayStream, cfg columnar.ArrowImportConfig) !ArrowStreamReader {
	cfg.validate()!
	if C.query_arrow_stream_is_nil(s) != 0 {
		return errors.new_literal(err_stream_abi, .corrupt, 'nil arrow stream')
	}
	if C.query_arrow_stream_is_released(s) != 0 {
		return errors.new_literal(err_stream_released, .closed, 'released arrow stream')
	}
	if C.query_arrow_stream_has_callbacks(s) == 0 {
		return errors.new_literal(err_stream_abi, .corrupt, 'arrow stream missing required callbacks')
	}

	raw_schema_mem := unsafe { C.query_arrow_stream_alloc_block(uint(sizeof(C.ArrowSchema))) }
	if raw_schema_mem == unsafe { nil } {
		return errors.new_literal(err_limit_exceeded, .unavailable, 'arrow schema buffer allocation failed')
	}
	mut raw_schema := unsafe { &C.ArrowSchema(raw_schema_mem) }
	defer {
		unsafe { C.query_arrow_stream_free(raw_schema_mem) }
	}
	rc := C.query_arrow_stream_call_get_schema(s, raw_schema)
	if rc != 0 {
		if C.query_arrow_stream_schema_is_released(raw_schema) == 0 {
			columnar.release_arrow_schema(mut raw_schema)
		}
		return errors.new_literal(err_stream_failed, .internal, 'arrow stream get_schema failed')
	}
	if C.query_arrow_stream_schema_is_released(raw_schema) != 0 {
		return errors.new_literal(err_stream_abi, .corrupt, 'arrow stream get_schema returned released schema')
	}

	mut sch := columnar.validate_arrow_schema(raw_schema, cfg) or {
		columnar.release_arrow_schema(mut raw_schema)
		return err
	}
	raw_st := unsafe { C.query_arrow_stream_alloc_block(uint(sizeof(ArrowStreamReaderState))) }
	if raw_st == unsafe { nil } {
		sch.destroy()
		columnar.release_arrow_schema(mut raw_schema)
		return errors.new_literal(err_limit_exceeded, .unavailable, 'arrow stream reader allocation failed')
	}
	mut st := unsafe { &ArrowStreamReaderState(raw_st) }
	C.query_arrow_stream_move(&st.c_stream, s)
	C.query_arrow_stream_move_schema(&st.c_schema, raw_schema)
	st.sch = sch
	st.cfg = cfg
	return ArrowStreamReader{
		state: st
	}
}

// import_arrow_stream_export imports an ArrowStreamExport without exposing C types to callers.
// Consumes and invalidates exp on success; leaves exp untouched on error.
pub fn import_arrow_stream_export(mut exp ArrowStreamExport, cfg columnar.ArrowImportConfig) !ArrowStreamReader {
	cfg.validate()!
	if !exp.is_valid() {
		return errors.new_literal(err_stream_released, .closed, 'arrow stream export released or invalid')
	}
	mut raw := exp.c_stream
	reader := import_arrow_stream(mut raw, cfg)!
	exp.release()
	return reader
}

fn reader_state_next(mut st ArrowStreamReaderState, mut ctx bctx.Context) !query.PullBatch {
	if st.closed {
		return errors.new_literal(err_closed, .closed, 'arrow stream reader is closed')
	}
	check_stream_ctx(&ctx) or {
		reader_release_stream_once(mut st)
		st.failed = true
		return err
	}
	if st.failed {
		return errors.new_literal(err_closed, .closed, 'arrow stream reader terminated after error')
	}
	if st.eos {
		return query.PullBatch{
			has_batch: false
		}
	}

	raw_arr_mem := unsafe { C.query_arrow_stream_alloc_block(uint(sizeof(C.ArrowArray))) }
	if raw_arr_mem == unsafe { nil } {
		reader_release_stream_once(mut st)
		st.failed = true
		return errors.new_literal(err_limit_exceeded, .unavailable, 'arrow array buffer allocation failed')
	}
	mut raw_arr := unsafe { &C.ArrowArray(raw_arr_mem) }
	defer {
		unsafe { C.query_arrow_stream_free(raw_arr_mem) }
	}
	rc := C.query_arrow_stream_call_get_next(&st.c_stream, raw_arr)
	if rc != 0 {
		reader_capture_last_error(mut st)
		if C.query_arrow_stream_array_is_released(raw_arr) == 0 {
			columnar.release_arrow_array(mut raw_arr)
		}
		reader_release_stream_once(mut st)
		st.failed = true
		return errors.new_literal(err_stream_failed, .internal, 'arrow stream get_next failed')
	}
	// Recheck context immediately after producer callback returns so mid-pull
	// cancellation or deadline expiration is observed without emitting a stale batch or EOF.
	check_stream_ctx(&ctx) or {
		if C.query_arrow_stream_array_is_released(raw_arr) == 0 {
			columnar.release_arrow_array(mut raw_arr)
		}
		reader_release_stream_once(mut st)
		st.failed = true
		return err
	}
	if C.query_arrow_stream_array_is_released(raw_arr) != 0 {
		st.eos = true
		reader_release_stream_once(mut st)
		return query.PullBatch{
			has_batch: false
		}
	}
	batch := columnar.import_arrow_array_with_schema(&st.c_schema, mut raw_arr, st.cfg) or {
		if C.query_arrow_stream_array_is_released(raw_arr) == 0 {
			columnar.release_arrow_array(mut raw_arr)
		}
		reader_release_stream_once(mut st)
		st.failed = true
		return err
	}
	return query.PullBatch{
		batch:     batch
		has_batch: true
	}
}

fn reader_source_pull_fn(mut ctx bctx.Context, user_data voidptr) !query.PullBatch {
	if user_data == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'nil arrow stream reader')
	}
	mut st := unsafe { &ArrowStreamReaderState(user_data) }
	return reader_state_next(mut st, mut ctx)
}

fn reader_source_close_fn(user_data voidptr) {
	if user_data == unsafe { nil } {
		return
	}
	mut st := unsafe { &ArrowStreamReaderState(user_data) }
	destroy_reader_state(mut st)
	unsafe { C.query_arrow_stream_free(user_data) }
}

// is_valid reports whether r holds an open, initialized ArrowStreamReader.
pub fn (r &ArrowStreamReader) is_valid() bool {
	return r.state != unsafe { nil } && !r.state.closed
}

// is_closed reports whether r has been closed or is uninitialized.
pub fn (r &ArrowStreamReader) is_closed() bool {
	return r.state == unsafe { nil } || r.state.closed
}

// last_error returns a borrowed view of the most recent producer get_last_error message
// captured on stream failure (empty string if none or destroyed; valid until next/close/destroy).
pub fn (r &ArrowStreamReader) last_error() string {
	if r.state == unsafe { nil } || r.state.last_err == unsafe { nil } {
		return ''
	}
	n := int(C.query_arrow_stream_cstr_len(r.state.last_err))
	if n <= 0 {
		return ''
	}
	return unsafe { tos(&u8(voidptr(r.state.last_err)), n) }
}

// schema returns an owned clone of the stream's validated codec.schema.Schema.
pub fn (r &ArrowStreamReader) schema() !schema.Schema {
	if r.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized arrow stream reader')
	}
	if r.state.closed {
		return errors.new_literal(err_closed, .closed, 'arrow stream reader is closed')
	}
	return clone_schema_local(&r.state.sch)
}

// next pulls and validates the next columnar.Batch from the Arrow C Stream.
// Returns query.PullBatch{ has_batch: false } on clean EOF (and releases the stream once).
pub fn (mut r ArrowStreamReader) next(mut ctx bctx.Context) !query.PullBatch {
	if r.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized arrow stream reader')
	}
	return reader_state_next(mut r.state, mut ctx)
}

// into_source_ref transfers ownership of r into a query.SourceRef suitable for Plan.open_pull.
// On success, r becomes empty (subsequent r.destroy() is a no-op) and PullCursor's
// close_fn releases the underlying ArrowArrayStream and reader state exactly once.
pub fn (mut r ArrowStreamReader) into_source_ref() !query.SourceRef {
	if r.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized arrow stream reader')
	}
	if r.state.closed {
		return errors.new_literal(err_closed, .closed, 'arrow stream reader is closed')
	}
	st := r.state
	src := query.new_source_ref(reader_source_pull_fn, reader_source_close_fn, voidptr(st))!
	r.state = unsafe { nil }
	return src
}

// close releases the underlying ArrowArrayStream and ArrowSchema idempotently.
pub fn (mut r ArrowStreamReader) close() {
	if r.state == unsafe { nil } || r.state.closed {
		return
	}
	destroy_reader_state(mut r.state)
}

// destroy releases all reader resources and frees internal state idempotently under -gc none.
pub fn (mut r ArrowStreamReader) destroy() {
	if r.state == unsafe { nil } {
		return
	}
	if !r.state.closed {
		destroy_reader_state(mut r.state)
	}
	unsafe { C.query_arrow_stream_free(voidptr(r.state)) }
	r.state = unsafe { nil }
}
