module query

import base.context as bctx
import base.errors
import codec.schema
import collections.hash
import query.columnar

// ExecConfig configures vectorized execution bounds, spill policy, and SipHash seed.
// Numeric NaN and overflow semantics are inherited directly from Plan.semantics().
pub struct ExecConfig {
pub:
	batch_size          int
	memory_budget_bytes u64
	spill_policy        SpillPolicy
	spill_dir           string
	max_spill_bytes     u64
	hash_seed           hash.HashSeed
}

// validate verifies positive bounds and explicit SpillPolicy requirements.
pub fn (c ExecConfig) validate() ! {
	if c.batch_size <= 0 || c.memory_budget_bytes == 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'exec batch_size and memory_budget_bytes must be positive')
	}
	if c.spill_policy == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'exec spill_policy must not be unset')
	}
	if c.spill_policy == .spill_to_dir && (c.spill_dir == '' || c.max_spill_bytes == 0) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'spill_to_dir requires spill_dir and max_spill_bytes > 0')
	}
	if c.spill_policy == .spill_memory_codec && c.max_spill_bytes == 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'spill_memory_codec requires max_spill_bytes > 0')
	}
}

// ExecStats reports execution row, batch, memory, spill, and channel handoff accounting.
pub struct ExecStats {
pub:
	batches_in        u64
	batches_out       u64
	rows_in           u64
	rows_out          u64
	peak_memory_bytes u64
	spilled_batches   u64
	spilled_bytes     u64
	batches_evicted   u64
	batches_dropped   u64
}

// BatchCursor is a single-owner fallible pull cursor emitting bounded columnar.Batch values.
// Independent of Plan once opened; call close() or destroy() idempotently under -gc none.
pub struct BatchCursor {
mut:
	batches     []columnar.Batch
	cursor_idx  int
	closed      bool
	eos         bool
	initialized bool
	st          ExecStats
}

fn free_batch_slice(mut batches []columnar.Batch) {
	for i in 0 .. batches.len {
		batches[i].destroy()
	}
	if batches.cap > 0 {
		unsafe { (&array(&batches)).free() }
	}
}

fn chunk_batches(batches []columnar.Batch, batch_size int) ![]columnar.Batch {
	mut total_chunks := 0
	for bi in 0 .. batches.len {
		rc := batches[bi].row_count()
		if rc > 0 {
			c := ceil_div_pos(rc, batch_size)
			if total_chunks > max_int - c {
				return errors.new_literal(err_overflow, .invalid_input, 'chunk count overflow')
			}
			total_chunks += c
		}
	}
	mut ok := false
	mut out := []columnar.Batch{cap: total_chunks}
	defer {
		if !ok {
			for i in 0 .. out.len {
				out[i].destroy()
			}
			if out.cap > 0 {
				unsafe { (&array(&out)).free() }
			}
		}
	}
	for bi in 0 .. batches.len {
		rc := batches[bi].row_count()
		mut off := 0
		for off < rc {
			rem := rc - off
			take := if rem < batch_size { rem } else { batch_size }
			out << batches[bi].slice(off, take)!
			off += take
		}
	}
	ok = true
	return out
}

fn merge_stats(a ExecStats, b ExecStats) ExecStats {
	peak := if a.peak_memory_bytes > b.peak_memory_bytes {
		a.peak_memory_bytes
	} else {
		b.peak_memory_bytes
	}
	return ExecStats{
		batches_in:        a.batches_in + b.batches_in
		batches_out:       b.batches_out
		rows_in:           a.rows_in + b.rows_in
		rows_out:          b.rows_out
		peak_memory_bytes: peak
		spilled_batches:   a.spilled_batches + b.spilled_batches
		spilled_bytes:     a.spilled_bytes + b.spilled_bytes
	}
}

fn batch_col_null_count(b &columnar.Batch, col_idx int, kind schema.FieldKind) !int {
	return match kind {
		.bool_t { b.bool_column_at(col_idx)!.null_count() }
		.i8_t { b.column_at[i8](col_idx)!.null_count() }
		.i16_t { b.column_at[i16](col_idx)!.null_count() }
		.i32_t { b.column_at[i32](col_idx)!.null_count() }
		.i64_t { b.column_at[i64](col_idx)!.null_count() }
		.u8_t { b.column_at[u8](col_idx)!.null_count() }
		.u16_t { b.column_at[u16](col_idx)!.null_count() }
		.u32_t { b.column_at[u32](col_idx)!.null_count() }
		.u64_t { b.column_at[u64](col_idx)!.null_count() }
		.f32_t { b.column_at[f32](col_idx)!.null_count() }
		.f64_t { b.column_at[f64](col_idx)!.null_count() }
		.string_t { b.string_column_at(col_idx)!.null_count() }
		.bytes_t { b.bytes_column_at(col_idx)!.null_count() }
		else { 0 }
	}
}

fn verify_batch_matches_schema(b &columnar.Batch, expected &schema.Schema) ! {
	if !b.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'source emitted invalid batch')
	}
	if b.column_count() != expected.field_count() {
		return errors.new_literal(err_schema_mismatch, .conflict, 'source batch column count mismatch')
	}
	for i in 0 .. expected.field_count() {
		efv := expected.field_at(i)!
		bfv := b.field_at(i)!
		if bfv.name != efv.name || bfv.kind != efv.kind {
			return errors.new_literal(err_schema_mismatch, .conflict, 'source batch field mismatch')
		}
		if efv.requirement == .required {
			if bfv.requirement != .required {
				return errors.new_literal(err_schema_mismatch, .conflict, 'required field cannot be nullable')
			}
			if batch_col_null_count(b, i, efv.kind)! > 0 {
				return errors.new_literal(err_schema_mismatch, .conflict, 'required field contains nulls')
			}
		}
	}
}

fn exec_filter_batch(b &columnar.Batch, preds []Expr, sem PlanSemantics) !(columnar.Batch, bool) {
	rc := b.row_count()
	if rc == 0 {
		return columnar.Batch{}, false
	}
	mut mask_res := eval_filter_mask_words(preds, b, sem)!
	defer {
		mask_res.destroy()
	}
	if mask_res.selected == 0 {
		return columnar.Batch{}, false
	}
	out_b := b.compact_mask(mask_res.words)!
	return out_b, true
}

fn exec_project_exprs_batch(b &columnar.Batch, exprs []Expr, out_schema &schema.Schema, sem PlanSemantics) !columnar.Batch {
	rc := b.row_count()
	cols := exprs.len
	mut eval_batches := []columnar.Batch{cap: cols}
	mut col_kinds := []schema.FieldKind{cap: cols}
	defer {
		for i in 0 .. eval_batches.len {
			eval_batches[i].destroy()
		}
		if eval_batches.cap > 0 {
			unsafe { (&array(&eval_batches)).free() }
		}
		if col_kinds.cap > 0 {
			unsafe { col_kinds.free() }
		}
	}
	mut sum_sbytes := u64(0)
	for ci in 0 .. cols {
		eval_batches << eval_expr(&exprs[ci], b, sem)!
		fk := out_schema.field_at(ci)!.kind
		col_kinds << fk
		if fk == .string_t {
			sv := eval_batches[ci].string_column_at(0)!
			for r in 0 .. rc {
				ts, valid := sv.at(r)!
				if valid {
					sum_sbytes += u64(ts.len())
				}
			}
		}
	}
	max_sbytes := if sum_sbytes == 0 {
		1
	} else if sum_sbytes > u64(max_i32) {
		max_i32
	} else {
		int(sum_sbytes)
	}
	max_r := if rc > 0 { rc } else { 1 }
	mut bb := alloc_slot[columnar.BatchBuilder]()!
	unsafe {
		*bb = columnar.new_batch_builder(out_schema, columnar.BatchConfig{
			max_rows:         max_r
			max_string_bytes: max_sbytes
			nan_policy:       make_col_nan_policy(sem.nan_policy)
		}) or {
			free_slot(bb)
			return err
		}
	}
	defer {
		bb.destroy()
		free_slot(bb)
	}
	for r in 0 .. rc {
		for ci in 0 .. cols {
			match col_kinds[ci] {
				.bool_t {
					v, valid := eval_batches[ci].bool_column_at(0)!.at(r)!
					if !valid {
						bb.append_null(ci)!
					} else {
						bb.append_bool(ci, v)!
					}
				}
				.i32_t {
					v, valid := eval_batches[ci].column_at[i32](0)!.at(r)!
					if !valid {
						bb.append_null(ci)!
					} else {
						bb.append_i32(ci, v)!
					}
				}
				.i64_t {
					v, valid := eval_batches[ci].column_at[i64](0)!.at(r)!
					if !valid {
						bb.append_null(ci)!
					} else {
						bb.append_i64(ci, v)!
					}
				}
				.u64_t {
					v, valid := eval_batches[ci].column_at[u64](0)!.at(r)!
					if !valid {
						bb.append_null(ci)!
					} else {
						bb.append_u64(ci, v)!
					}
				}
				.f32_t {
					v, valid := eval_batches[ci].column_at[f32](0)!.at(r)!
					if !valid {
						bb.append_null(ci)!
					} else {
						bb.append_f32(ci, v)!
					}
				}
				.f64_t {
					v, valid := eval_batches[ci].column_at[f64](0)!.at(r)!
					if !valid {
						bb.append_null(ci)!
					} else {
						bb.append_f64(ci, v)!
					}
				}
				.string_t {
					ts, valid := eval_batches[ci].string_column_at(0)!.at(r)!
					if !valid {
						bb.append_null(ci)!
					} else {
						s := ts.clone_string()!
						bb.append_string(ci, s) or {
							if s.len > 0 {
								unsafe { s.free() }
							}
							return err
						}
						if s.len > 0 {
							unsafe { s.free() }
						}
					}
				}
				else {
					return errors.new_literal(err_unsupported, .unsupported, 'unsupported project_exprs output type')
				}
			}
		}
	}
	res := bb.finish()!
	return res
}

struct SortKeyView {
mut:
	kind     schema.FieldKind
	col_bool columnar.BoolColumnView
	col_i8   columnar.ColumnView[i8]
	col_i16  columnar.ColumnView[i16]
	col_i32  columnar.ColumnView[i32]
	col_i64  columnar.ColumnView[i64]
	col_u8   columnar.ColumnView[u8]
	col_u16  columnar.ColumnView[u16]
	col_u32  columnar.ColumnView[u32]
	col_u64  columnar.ColumnView[u64]
	col_f32  columnar.ColumnView[f32]
	col_f64  columnar.ColumnView[f64]
	col_str  columnar.StringColumnView
}

fn resolve_sort_key_view(batch &columnar.Batch, col_idx int, kind schema.FieldKind) !SortKeyView {
	mut sv := SortKeyView{
		kind: kind
	}
	match kind {
		.bool_t { sv.col_bool = batch.bool_column_at(col_idx)! }
		.i8_t { sv.col_i8 = batch.column_at[i8](col_idx)! }
		.i16_t { sv.col_i16 = batch.column_at[i16](col_idx)! }
		.i32_t { sv.col_i32 = batch.column_at[i32](col_idx)! }
		.i64_t { sv.col_i64 = batch.column_at[i64](col_idx)! }
		.u8_t { sv.col_u8 = batch.column_at[u8](col_idx)! }
		.u16_t { sv.col_u16 = batch.column_at[u16](col_idx)! }
		.u32_t { sv.col_u32 = batch.column_at[u32](col_idx)! }
		.u64_t { sv.col_u64 = batch.column_at[u64](col_idx)! }
		.f32_t { sv.col_f32 = batch.column_at[f32](col_idx)! }
		.f64_t { sv.col_f64 = batch.column_at[f64](col_idx)! }
		.string_t { sv.col_str = batch.string_column_at(col_idx)! }
		else {
			return errors.new_literal(err_type_mismatch, .invalid_input, 'unsupported sort column kind')
		}
	}
	return sv
}

fn compare_sort_key_views(va_view &SortKeyView, ra int, vb_view &SortKeyView, rb int, key SortKey) int {
	mut a_null := false
	mut b_null := false
	mut cmp := 0
	match va_view.kind {
		.bool_t {
			va := va_view.col_bool.value(ra)
			vb := vb_view.col_bool.value(rb)
			a_null = va == none
			b_null = vb == none
			if a := va {
				if b := vb {
					if a != b {
						cmp = if !a && b { -1 } else { 1 }
					}
				}
			}
		}
		.i8_t {
			va := va_view.col_i8.value(ra)
			vb := vb_view.col_i8.value(rb)
			a_null = va == none
			b_null = vb == none
			if a := va {
				if b := vb {
					cmp = if a < b {
						-1
					} else if a > b {
						1
					} else {
						0
					}
				}
			}
		}
		.i16_t {
			va := va_view.col_i16.value(ra)
			vb := vb_view.col_i16.value(rb)
			a_null = va == none
			b_null = vb == none
			if a := va {
				if b := vb {
					cmp = if a < b {
						-1
					} else if a > b {
						1
					} else {
						0
					}
				}
			}
		}
		.i32_t {
			va := va_view.col_i32.value(ra)
			vb := vb_view.col_i32.value(rb)
			a_null = va == none
			b_null = vb == none
			if a := va {
				if b := vb {
					cmp = if a < b {
						-1
					} else if a > b {
						1
					} else {
						0
					}
				}
			}
		}
		.i64_t {
			va := va_view.col_i64.value(ra)
			vb := vb_view.col_i64.value(rb)
			a_null = va == none
			b_null = vb == none
			if a := va {
				if b := vb {
					cmp = if a < b {
						-1
					} else if a > b {
						1
					} else {
						0
					}
				}
			}
		}
		.u8_t {
			va := va_view.col_u8.value(ra)
			vb := vb_view.col_u8.value(rb)
			a_null = va == none
			b_null = vb == none
			if a := va {
				if b := vb {
					cmp = if a < b {
						-1
					} else if a > b {
						1
					} else {
						0
					}
				}
			}
		}
		.u16_t {
			va := va_view.col_u16.value(ra)
			vb := vb_view.col_u16.value(rb)
			a_null = va == none
			b_null = vb == none
			if a := va {
				if b := vb {
					cmp = if a < b {
						-1
					} else if a > b {
						1
					} else {
						0
					}
				}
			}
		}
		.u32_t {
			va := va_view.col_u32.value(ra)
			vb := vb_view.col_u32.value(rb)
			a_null = va == none
			b_null = vb == none
			if a := va {
				if b := vb {
					cmp = if a < b {
						-1
					} else if a > b {
						1
					} else {
						0
					}
				}
			}
		}
		.u64_t {
			va := va_view.col_u64.value(ra)
			vb := vb_view.col_u64.value(rb)
			a_null = va == none
			b_null = vb == none
			if a := va {
				if b := vb {
					cmp = if a < b {
						-1
					} else if a > b {
						1
					} else {
						0
					}
				}
			}
		}
		.f32_t {
			va := va_view.col_f32.value(ra)
			vb := vb_view.col_f32.value(rb)
			a_null = va == none
			b_null = vb == none
			if a := va {
				if b := vb {
					cmp = compare_f64_total(f64(a), f64(b))
				}
			}
		}
		.f64_t {
			va := va_view.col_f64.value(ra)
			vb := vb_view.col_f64.value(rb)
			a_null = va == none
			b_null = vb == none
			if a := va {
				if b := vb {
					cmp = compare_f64_total(a, b)
				}
			}
		}
		.string_t {
			ta := va_view.col_str.value(ra)
			tb := vb_view.col_str.value(rb)
			a_null = ta == none
			b_null = tb == none
			if a := ta {
				if b := tb {
					cmp = a.compare_lex(b)
				}
			}
		}
		else {}
	}
	if a_null && b_null {
		return 0
	}
	if a_null {
		return if key.nulls == .nulls_first { -1 } else { 1 }
	}
	if b_null {
		return if key.nulls == .nulls_first { 1 } else { -1 }
	}
	return if key.direction == .desc { -cmp } else { cmp }
}

fn validate_non_finite_all_float_cols(inputs []columnar.Batch, s &schema.Schema) ! {
	cols := s.field_count()
	for ci in 0 .. cols {
		fv := s.field_at(ci)!
		if fv.kind == .f64_t {
			for bi in 0 .. inputs.len {
				cv := inputs[bi].column_at[f64](ci)!
				rc := inputs[bi].row_count()
				for r in 0 .. rc {
					if v := cv.value(r) {
						if !is_finite_f64(v) {
							return errors.new_literal(err_non_finite, .invalid_input, 'non-finite f64 in sort')
						}
					}
				}
			}
		} else if fv.kind == .f32_t {
			for bi in 0 .. inputs.len {
				cv := inputs[bi].column_at[f32](ci)!
				rc := inputs[bi].row_count()
				for r in 0 .. rc {
					if v := cv.value(r) {
						if !is_finite_f32(v) {
							return errors.new_literal(err_non_finite, .invalid_input, 'non-finite f32 in sort')
						}
					}
				}
			}
		}
	}
}

fn compare_sort_rows_cached(views []SortKeyView, ra int, rb int, keys []SortKey) int {
	for ki in 0 .. keys.len {
		c := compare_sort_key_views(&views[ki], ra, &views[ki], rb, keys[ki])
		if c != 0 {
			return c
		}
	}
	return 0
}

struct TopNEntry {
	batch_idx int
	view_slot int
	row_idx   int
	ordinal   i64
}

fn topn_entry_less(a TopNEntry, b TopNEntry, flat_views []SortKeyView, n_keys int, keys []SortKey) bool {
	base_a := a.view_slot * n_keys
	base_b := b.view_slot * n_keys
	for ki in 0 .. n_keys {
		c := compare_sort_key_views(&flat_views[base_a + ki], a.row_idx, &flat_views[base_b + ki],
			b.row_idx, keys[ki])
		if c != 0 {
			return c < 0
		}
	}
	return a.ordinal < b.ordinal
}

fn topn_sift_up(mut heap []TopNEntry, start_idx int, flat_views []SortKeyView, n_keys int, keys []SortKey) {
	mut idx := start_idx
	for idx > 0 {
		parent := (idx - 1) / 2
		// Max-heap: heap[parent] must be >= heap[idx] under topn_entry_less.
		if topn_entry_less(heap[parent], heap[idx], flat_views, n_keys, keys) {
			tmp := heap[parent]
			heap[parent] = heap[idx]
			heap[idx] = tmp
			idx = parent
		} else {
			break
		}
	}
}

fn topn_sift_down(mut heap []TopNEntry, start_idx int, heap_len int, flat_views []SortKeyView, n_keys int, keys []SortKey) {
	mut idx := start_idx
	for {
		left := idx * 2 + 1
		if left >= heap_len {
			break
		}
		mut largest := left
		right := left + 1
		if right < heap_len && topn_entry_less(heap[left], heap[right], flat_views, n_keys, keys) {
			largest = right
		}
		if topn_entry_less(heap[idx], heap[largest], flat_views, n_keys, keys) {
			tmp := heap[idx]
			heap[idx] = heap[largest]
			heap[largest] = tmp
			idx = largest
		} else {
			break
		}
	}
}

struct TopNOutColView {
mut:
	kind      schema.FieldKind
	col_bool  columnar.BoolColumnView
	col_i8    columnar.ColumnView[i8]
	col_i16   columnar.ColumnView[i16]
	col_i32   columnar.ColumnView[i32]
	col_i64   columnar.ColumnView[i64]
	col_u8    columnar.ColumnView[u8]
	col_u16   columnar.ColumnView[u16]
	col_u32   columnar.ColumnView[u32]
	col_u64   columnar.ColumnView[u64]
	col_f32   columnar.ColumnView[f32]
	col_f64   columnar.ColumnView[f64]
	col_str   columnar.StringColumnView
	col_bytes columnar.BytesColumnView
}

fn resolve_topn_out_col_view(batch &columnar.Batch, col_idx int, kind schema.FieldKind) !TopNOutColView {
	mut ov := TopNOutColView{
		kind: kind
	}
	match kind {
		.bool_t { ov.col_bool = batch.bool_column_at(col_idx)! }
		.i8_t { ov.col_i8 = batch.column_at[i8](col_idx)! }
		.i16_t { ov.col_i16 = batch.column_at[i16](col_idx)! }
		.i32_t { ov.col_i32 = batch.column_at[i32](col_idx)! }
		.i64_t { ov.col_i64 = batch.column_at[i64](col_idx)! }
		.u8_t { ov.col_u8 = batch.column_at[u8](col_idx)! }
		.u16_t { ov.col_u16 = batch.column_at[u16](col_idx)! }
		.u32_t { ov.col_u32 = batch.column_at[u32](col_idx)! }
		.u64_t { ov.col_u64 = batch.column_at[u64](col_idx)! }
		.f32_t { ov.col_f32 = batch.column_at[f32](col_idx)! }
		.f64_t { ov.col_f64 = batch.column_at[f64](col_idx)! }
		.string_t { ov.col_str = batch.string_column_at(col_idx)! }
		.bytes_t { ov.col_bytes = batch.bytes_column_at(col_idx)! }
		else {
			return errors.new_literal(err_type_mismatch, .invalid_input, 'unsupported column kind')
		}
	}
	return ov
}

fn append_topn_string_cell(sv columnar.StringColumnView, row int, ci int, mut bb columnar.BatchBuilder) ! {
	ts, valid := sv.at(row)!
	if !valid {
		bb.append_null(ci)!
		return
	}
	s := ts.clone_string()!
	defer {
		if s.len > 0 {
			unsafe { s.free() }
		}
	}
	bb.append_string(ci, s)!
}

fn append_topn_bytes_cell(bv columnar.BytesColumnView, row int, ci int, mut bb columnar.BatchBuilder) ! {
	v, valid := bv.at(row)!
	if !valid {
		bb.append_null(ci)!
		return
	}
	mut tmp := []u8{len: v.len(), cap: v.len()}
	defer {
		if tmp.cap > 0 {
			unsafe { tmp.free() }
		}
	}
	for i := 0; i < v.len(); i++ {
		tmp[i] = v.at(i)!
	}
	bb.append_bytes(ci, tmp)!
}

fn append_topn_out_cell(ov &TopNOutColView, row int, ci int, mut bb columnar.BatchBuilder) ! {
	match ov.kind {
		.bool_t {
			if v := ov.col_bool.value(row) {
				bb.append_bool(ci, v)!
			} else {
				bb.append_null(ci)!
			}
		}
		.i8_t {
			if v := ov.col_i8.value(row) {
				bb.append_i8(ci, v)!
			} else {
				bb.append_null(ci)!
			}
		}
		.i16_t {
			if v := ov.col_i16.value(row) {
				bb.append_i16(ci, v)!
			} else {
				bb.append_null(ci)!
			}
		}
		.i32_t {
			if v := ov.col_i32.value(row) {
				bb.append_i32(ci, v)!
			} else {
				bb.append_null(ci)!
			}
		}
		.i64_t {
			if v := ov.col_i64.value(row) {
				bb.append_i64(ci, v)!
			} else {
				bb.append_null(ci)!
			}
		}
		.u8_t {
			if v := ov.col_u8.value(row) {
				bb.append_u8(ci, v)!
			} else {
				bb.append_null(ci)!
			}
		}
		.u16_t {
			if v := ov.col_u16.value(row) {
				bb.append_u16(ci, v)!
			} else {
				bb.append_null(ci)!
			}
		}
		.u32_t {
			if v := ov.col_u32.value(row) {
				bb.append_u32(ci, v)!
			} else {
				bb.append_null(ci)!
			}
		}
		.u64_t {
			if v := ov.col_u64.value(row) {
				bb.append_u64(ci, v)!
			} else {
				bb.append_null(ci)!
			}
		}
		.f32_t {
			if v := ov.col_f32.value(row) {
				bb.append_f32(ci, v)!
			} else {
				bb.append_null(ci)!
			}
		}
		.f64_t {
			if v := ov.col_f64.value(row) {
				bb.append_f64(ci, v)!
			} else {
				bb.append_null(ci)!
			}
		}
		.string_t {
			append_topn_string_cell(ov.col_str, row, ci, mut bb)!
		}
		.bytes_t {
			append_topn_bytes_cell(ov.col_bytes, row, ci, mut bb)!
		}
		else {
			return errors.new_literal(err_type_mismatch, .invalid_input, 'unsupported column kind')
		}
	}
}

fn kind_fixed_bytes_est(k schema.FieldKind) u64 {
	return match k {
		.i8_t, .u8_t { u64(1) }
		.i16_t, .u16_t { u64(2) }
		.i32_t, .u32_t, .f32_t { u64(4) }
		.i64_t, .u64_t, .f64_t { u64(8) }
		else { u64(0) }
	}
}

fn slice_sorted_batches(sorted []columnar.Batch, offset int, count int, batch_size int) !([]columnar.Batch, u64) {
	mut raw := []columnar.Batch{cap: sorted.len}
	defer {
		for i in 0 .. raw.len {
			raw[i].destroy()
		}
		if raw.cap > 0 {
			unsafe { (&array(&raw)).free() }
		}
	}
	mut skip := offset
	mut rem := count
	mut rows_out := u64(0)
	for i in 0 .. sorted.len {
		if rem == 0 {
			break
		}
		rc := sorted[i].row_count()
		if skip >= rc {
			skip -= rc
			continue
		}
		start := skip
		skip = 0
		avail := rc - start
		take := if avail < rem { avail } else { rem }
		if take > 0 {
			raw << sorted[i].slice(start, take)!
			rem -= take
			rows_out += u64(take)
		}
	}
	out := chunk_batches(raw, batch_size)!
	return out, rows_out
}

fn exec_topn_batches(mut ctx bctx.Context, inputs []columnar.Batch, in_schema &schema.Schema, keys []SortKey, offset int, count int, sem PlanSemantics, exec_cfg ExecConfig) !([]columnar.Batch, ExecStats) {
	check_ctx_ready(&ctx)!
	mut actual_s_slot := alloc_slot[schema.Schema]()!
	mut has_actual_s := false
	defer {
		if has_actual_s {
			actual_s_slot.destroy()
		}
		free_slot(actual_s_slot)
	}
	if inputs.len > 0 {
		unsafe {
			*actual_s_slot = inputs[0].clone_schema()!
		}
		has_actual_s = true
	}
	effective_schema := if has_actual_s { actual_s_slot } else { in_schema }

	// Validate .reject_nan across ALL scanned rows and ALL float columns (key and non-key)
	// for strict parity with full sort (concat_batches_with_schema + exec_sort_batches).
	if sem.nan_policy == .reject_nan {
		validate_non_finite_all_float_cols(inputs, effective_schema)!
	}

	mut total_rows := 0
	for bi in 0 .. inputs.len {
		rc := inputs[bi].row_count()
		if total_rows > max_int - rc {
			return errors.new_literal(err_overflow, .invalid_input, 'top-n row count overflow')
		}
		total_rows += rc
	}
	if total_rows == 0 || count == 0 || offset >= total_rows {
		return []columnar.Batch{}, ExecStats{
			batches_in:        u64(inputs.len)
			batches_out:       0
			rows_in:           u64(total_rows)
			rows_out:          0
			peak_memory_bytes: 0
		}
	}

	k_u64 := u64(offset) + u64(count)
	// When offset + count >= total_rows, fall back to full sort + slice so Top-N never
	// requires a larger memory budget or extra heap overhead than full sort.
	if k_u64 >= u64(total_rows) {
		mut sorted, sst := exec_sort_batches(mut ctx, inputs, in_schema, keys, sem, exec_cfg)!
		defer {
			free_batch_slice(mut sorted)
		}
		out, rows_out := slice_sorted_batches(sorted, offset, count, exec_cfg.batch_size)!
		return out, ExecStats{
			batches_in:        sst.batches_in
			batches_out:       u64(out.len)
			rows_in:           sst.rows_in
			rows_out:          rows_out
			peak_memory_bytes: sst.peak_memory_bytes
		}
	}
	k := int(k_u64)
	n_keys := keys.len
	// Strictly O(K) view-slot pool: at most K batches can have live entries in the heap
	// simultaneously, plus 1 active slot for the batch currently being scanned.
	max_slots := if inputs.len < k + 1 { inputs.len } else { k + 1 }
	heap_bytes := checked_mul_u64(u64(k), u64(sizeof(TopNEntry)))!
	view_count := checked_mul_u64(u64(max_slots), u64(n_keys))!
	views_bytes := checked_mul_u64(view_count, u64(sizeof(SortKeyView)))!
	work_mem0 := checked_add_u64(heap_bytes, views_bytes)!
	work_mem := checked_add_u64(work_mem0, u64(64))!
	if work_mem > exec_cfg.memory_budget_bytes {
		return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'top-n working memory exceeds memory_budget_bytes')
	}

	mut key_indices := []int{cap: n_keys}
	mut key_kinds := []schema.FieldKind{cap: n_keys}
	defer {
		if key_indices.cap > 0 {
			unsafe { key_indices.free() }
		}
		if key_kinds.cap > 0 {
			unsafe { key_kinds.free() }
		}
	}
	for sk in keys {
		ci, ck := find_schema_col_index(effective_schema, sk.column)!
		key_indices << ci
		key_kinds << ck
	}

	flat_len := max_slots * n_keys
	mut flat_views := []SortKeyView{len: flat_len, cap: flat_len}
	mut slot_refcnt := []int{len: max_slots, cap: max_slots}
	mut free_slots := []int{len: max_slots, cap: max_slots}
	mut free_top := max_slots
	mut heap := []TopNEntry{cap: k}
	defer {
		if flat_views.cap > 0 {
			unsafe { flat_views.free() }
		}
		if slot_refcnt.cap > 0 {
			unsafe { slot_refcnt.free() }
		}
		if free_slots.cap > 0 {
			unsafe { free_slots.free() }
		}
		if heap.cap > 0 {
			unsafe { heap.free() }
		}
	}
	for s_i := 0; s_i < max_slots; s_i++ {
		free_slots[s_i] = max_slots - 1 - s_i
	}

	mut global_ord := i64(0)
	for bi in 0 .. inputs.len {
		check_ctx_ready(&ctx)!
		rc := inputs[bi].row_count()
		if rc == 0 {
			continue
		}
		free_top--
		cur_slot := free_slots[free_top]
		slot_refcnt[cur_slot] = 0
		base_slot := cur_slot * n_keys
		for ki in 0 .. n_keys {
			flat_views[base_slot + ki] = resolve_sort_key_view(&inputs[bi], key_indices[ki],
				key_kinds[ki])!
		}
		for r in 0 .. rc {
			if (r & 4095) == 0 && r > 0 {
				check_ctx_ready(&ctx)!
			}
			cand := TopNEntry{
				batch_idx: bi
				view_slot: cur_slot
				row_idx:   r
				ordinal:   global_ord
			}
			global_ord++
			if heap.len < k {
				heap << cand
				slot_refcnt[cur_slot]++
				topn_sift_up(mut heap, heap.len - 1, flat_views, n_keys, keys)
			} else if topn_entry_less(cand, heap[0], flat_views, n_keys, keys) {
				old_slot := heap[0].view_slot
				heap[0] = cand
				slot_refcnt[cur_slot]++
				slot_refcnt[old_slot]--
				if slot_refcnt[old_slot] == 0 && old_slot != cur_slot {
					free_slots[free_top] = old_slot
					free_top++
				}
				topn_sift_down(mut heap, 0, heap.len, flat_views, n_keys, keys)
			}
		}
		if slot_refcnt[cur_slot] == 0 {
			free_slots[free_top] = cur_slot
			free_top++
		}
	}

	// Heapsort max-heap into exact ascending topn_entry_less order in-place.
	for end := heap.len - 1; end > 0; end-- {
		tmp := heap[0]
		heap[0] = heap[end]
		heap[end] = tmp
		topn_sift_down(mut heap, 0, end, flat_views, n_keys, keys)
	}

	out_n := heap.len - offset
	if out_n <= 0 {
		return []columnar.Batch{}, ExecStats{
			batches_in:        u64(inputs.len)
			batches_out:       0
			rows_in:           u64(total_rows)
			rows_out:          0
			peak_memory_bytes: work_mem
		}
	}

	all_cols := effective_schema.field_count()
	mut all_kinds := []schema.FieldKind{cap: all_cols}
	defer {
		if all_kinds.cap > 0 {
			unsafe { all_kinds.free() }
		}
	}
	for ci in 0 .. all_cols {
		all_kinds << effective_schema.field_at(ci)!.kind
	}

	// Resolve output views once per contributing input batch (avoiding O(K*N) slice null rescans).
	mut batch_to_slot := []int{len: inputs.len, cap: inputs.len, init: -1}
	mut unique_batches := []int{cap: if inputs.len < out_n { inputs.len } else { out_n }}
	defer {
		unsafe {
			batch_to_slot.free()
			unique_batches.free()
		}
	}
	for j in offset .. heap.len {
		bi := heap[j].batch_idx
		if batch_to_slot[bi] < 0 {
			batch_to_slot[bi] = unique_batches.len
			unique_batches << bi
		}
	}
	out_views_len := unique_batches.len * all_cols
	mut out_views := []TopNOutColView{cap: out_views_len}
	defer {
		if out_views.cap > 0 {
			unsafe { out_views.free() }
		}
	}
	for ub in unique_batches {
		for ci in 0 .. all_cols {
			out_views << resolve_topn_out_col_view(&inputs[ub], ci, all_kinds[ci])!
		}
	}

	// Compute exact per-column output footprint and check total budget BEFORE allocating BatchBuilder.
	mut max_col_var_bytes := u64(0)
	mut n_var_cols := u64(0)
	mut fixed_out_bytes := u64(0)
	vbytes := u64((out_n + 7) / 8)
	for ci in 0 .. all_cols {
		ck := all_kinds[ci]
		if ck == .string_t {
			n_var_cols++
			mut col_var := u64(0)
			for j in offset .. heap.len {
				e := heap[j]
				slot := batch_to_slot[e.batch_idx]
				if ts := out_views[slot * all_cols + ci].col_str.value(e.row_idx) {
					col_var = checked_add_u64(col_var, u64(ts.len()))!
				}
			}
			if col_var > max_col_var_bytes {
				max_col_var_bytes = col_var
			}
			off_bytes := checked_mul_u64(u64(out_n + 1), u64(sizeof(i32)))!
			fixed_out_bytes = checked_add_u64(fixed_out_bytes, checked_add_u64(off_bytes,
				vbytes)!)!
		} else if ck == .bytes_t {
			n_var_cols++
			mut col_var := u64(0)
			for j in offset .. heap.len {
				e := heap[j]
				slot := batch_to_slot[e.batch_idx]
				if v := out_views[slot * all_cols + ci].col_bytes.value(e.row_idx) {
					col_var = checked_add_u64(col_var, u64(v.len()))!
				}
			}
			if col_var > max_col_var_bytes {
				max_col_var_bytes = col_var
			}
			off_bytes := checked_mul_u64(u64(out_n + 1), u64(sizeof(i32)))!
			fixed_out_bytes = checked_add_u64(fixed_out_bytes, checked_add_u64(off_bytes,
				vbytes)!)!
		} else if ck == .bool_t {
			fixed_out_bytes = checked_add_u64(fixed_out_bytes, vbytes + vbytes)!
		} else {
			es := kind_fixed_bytes_est(ck)
			col_b := checked_mul_u64(u64(out_n), es)!
			fixed_out_bytes = checked_add_u64(fixed_out_bytes, checked_add_u64(col_b,
				vbytes)!)!
		}
	}
	if max_col_var_bytes > u64(max_i32) {
		return errors.new_literal(err_overflow, .invalid_input, 'top-n varwidth bytes overflow')
	}
	max_sbytes := if max_col_var_bytes == 0 { u64(1) } else { max_col_var_bytes }
	reserved_var_bytes := checked_mul_u64(n_var_cols, max_sbytes)!
	est_out_mem := checked_add_u64(fixed_out_bytes, reserved_var_bytes)!
	pre_total_mem := checked_add_u64(work_mem, est_out_mem)!
	if pre_total_mem > exec_cfg.memory_budget_bytes {
		return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'top-n memory exceeds memory_budget_bytes')
	}

	nan_col := make_col_nan_policy(sem.nan_policy)
	mut bb := alloc_slot[columnar.BatchBuilder]()!
	unsafe {
		*bb = columnar.new_batch_builder(effective_schema, columnar.BatchConfig{
			max_rows:         out_n
			max_string_bytes: max_sbytes
			nan_policy:       nan_col
		}) or {
			free_slot(bb)
			return err
		}
	}
	for j in offset .. heap.len {
		e := heap[j]
		slot := batch_to_slot[e.batch_idx]
		for ci in 0 .. all_cols {
			append_topn_out_cell(unsafe { &out_views[slot * all_cols + ci] }, e.row_idx,
				ci, mut bb) or {
				bb.destroy()
				free_slot(bb)
				return err
			}
		}
	}
	mut out_batch := bb.finish() or {
		bb.destroy()
		free_slot(bb)
		return err
	}
	bb.destroy()
	free_slot(bb)

	actual_mem := checked_add_u64(work_mem, out_batch.size_bytes())!
	peak_mem := if pre_total_mem > actual_mem { pre_total_mem } else { actual_mem }
	if peak_mem > exec_cfg.memory_budget_bytes {
		out_batch.destroy()
		return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'top-n memory exceeds memory_budget_bytes')
	}

	mut single := []columnar.Batch{cap: 1}
	single << out_batch
	defer {
		out_batch.destroy()
		if single.cap > 0 {
			unsafe { (&array(&single)).free() }
		}
	}
	chunked := chunk_batches(single, exec_cfg.batch_size)!
	return chunked, ExecStats{
		batches_in:        u64(inputs.len)
		batches_out:       u64(chunked.len)
		rows_in:           u64(total_rows)
		rows_out:          u64(out_n)
		peak_memory_bytes: peak_mem
	}
}

fn exec_sort_batches(mut ctx bctx.Context, inputs []columnar.Batch, in_schema &schema.Schema, keys []SortKey, sem PlanSemantics, exec_cfg ExecConfig) !([]columnar.Batch, ExecStats) {
	check_ctx_ready(&ctx)!
	mut actual_s_slot := alloc_slot[schema.Schema]()!
	mut has_actual_s := false
	defer {
		if has_actual_s {
			actual_s_slot.destroy()
		}
		free_slot(actual_s_slot)
	}
	if inputs.len > 0 {
		unsafe {
			*actual_s_slot = inputs[0].clone_schema()!
		}
		has_actual_s = true
	}
	effective_schema := if has_actual_s { actual_s_slot } else { in_schema }
	if sem.nan_policy == .reject_nan {
		validate_non_finite_all_float_cols(inputs, effective_schema)!
	}
	nan_col := make_col_nan_policy(sem.nan_policy)
	mut all_b := alloc_slot[columnar.Batch]()!
	unsafe {
		*all_b = concat_batches_with_schema(inputs, effective_schema, nan_col) or {
			free_slot(all_b)
			return err
		}
	}
	n := all_b.row_count()
	if n == 0 {
		all_b.destroy()
		free_slot(all_b)
		return []columnar.Batch{}, ExecStats{
			batches_in: u64(inputs.len)
		}
	}
	sort_mem := all_b.size_bytes() + u64(n) * u64(sizeof(int)) * 2 + 64
	if sort_mem > exec_cfg.memory_budget_bytes {
		all_b.destroy()
		free_slot(all_b)
		return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'sort memory exceeds memory_budget_bytes')
	}
	mut views := []SortKeyView{cap: keys.len}
	mut indices := []int{len: n}
	mut scratch := []int{len: n}
	defer {
		all_b.destroy()
		free_slot(all_b)
		if views.cap > 0 {
			unsafe { views.free() }
		}
		if indices.cap > 0 {
			unsafe { indices.free() }
		}
		if scratch.cap > 0 {
			unsafe { scratch.free() }
		}
	}
	for k in keys {
		ci, ck := find_schema_col_index(effective_schema, k.column)!
		views << resolve_sort_key_view(all_b, ci, ck)!
	}

	for i in 0 .. n {
		indices[i] = i
	}

	// Bottom-up stable merge sort
	mut width := 1
	for width < n {
		check_ctx_ready(&ctx)!
		mut i := 0
		for i < n {
			left := i
			mid := if i + width < n { i + width } else { n }
			right := if i + 2 * width < n { i + 2 * width } else { n }
			mut l := left
			mut r := mid
			mut k := left
			for l < mid && r < right {
				c := compare_sort_rows_cached(views, indices[l], indices[r], keys)
				if c <= 0 {
					scratch[k] = indices[l]
					l++
				} else {
					scratch[k] = indices[r]
					r++
				}
				k++
			}
			for l < mid {
				scratch[k] = indices[l]
				l++
				k++
			}
			for r < right {
				scratch[k] = indices[r]
				r++
				k++
			}
			for p in left .. right {
				indices[p] = scratch[p]
			}
			i += 2 * width
		}
		width *= 2
	}

	mut sel := alloc_slot[columnar.Selection]()!
	unsafe {
		*sel = columnar.new_selection(indices, n, .allow_reorder) or {
			free_slot(sel)
			return err
		}
	}
	mut sorted := sel.compact(all_b, .allow_reorder) or {
		sel.destroy()
		free_slot(sel)
		return err
	}
	sel.destroy()
	free_slot(sel)
	mut single := []columnar.Batch{cap: 1}
	single << sorted
	defer {
		sorted.destroy()
		if single.cap > 0 {
			unsafe { (&array(&single)).free() }
		}
	}
	chunked := chunk_batches(single, exec_cfg.batch_size)!
	return chunked, ExecStats{
		batches_in:        u64(inputs.len)
		batches_out:       u64(chunked.len)
		rows_in:           u64(n)
		rows_out:          u64(n)
		peak_memory_bytes: sort_mem
	}
}

fn exec_node_scan_batch(mut ctx bctx.Context, node &PlanNode, exec_cfg ExecConfig) !([]columnar.Batch, ExecStats) {
	mut raw := []columnar.Batch{cap: node.batches.len}
	defer {
		for i in 0 .. raw.len {
			raw[i].destroy()
		}
		if raw.cap > 0 {
			unsafe { (&array(&raw)).free() }
		}
	}
	mut rows_in := u64(0)
	for i in 0 .. node.batches.len {
		check_ctx_ready(&ctx)!
		rows_in += u64(node.batches[i].row_count())
		if node.needed_cols.len > 0 {
			raw << node.batches[i].project(node.needed_cols)!
		} else {
			raw << node.batches[i].slice(0, node.batches[i].row_count())!
		}
	}
	out := chunk_batches(raw, exec_cfg.batch_size)!
	return out, ExecStats{
		batches_in:  u64(node.batches.len)
		batches_out: u64(out.len)
		rows_in:     rows_in
		rows_out:    rows_in
	}
}

fn exec_node_scan_source(mut ctx bctx.Context, node &PlanNode, exec_cfg ExecConfig) !([]columnar.Batch, ExecStats) {
	mut raw := []columnar.Batch{cap: 8}
	defer {
		for i in 0 .. raw.len {
			raw[i].destroy()
		}
		if raw.cap > 0 {
			unsafe { (&array(&raw)).free() }
		}
	}
	mut batches_in := u64(0)
	mut rows_in := u64(0)
	for {
		check_ctx_ready(&ctx)!
		mut b, has := node.source.next(mut ctx)!
		if !has {
			break
		}
		verify_batch_matches_schema(&b, &node.declared_schema) or {
			b.destroy()
			return err
		}
		batches_in++
		rows_in += u64(b.row_count())
		if node.needed_cols.len > 0 {
			proj := b.project(node.needed_cols) or {
				b.destroy()
				return err
			}
			b.destroy()
			append_batch_owned(mut raw, proj)
		} else {
			append_batch_owned(mut raw, b)
		}
	}
	out := chunk_batches(raw, exec_cfg.batch_size)!
	return out, ExecStats{
		batches_in:  batches_in
		batches_out: u64(out.len)
		rows_in:     rows_in
		rows_out:    rows_in
	}
}

fn exec_node_filter(mut ctx bctx.Context, p &Plan, node &PlanNode, exec_cfg ExecConfig) !([]columnar.Batch, ExecStats) {
	mut child_batches, child_st := exec_plan_node(mut ctx, p, node.left, exec_cfg)!
	mut raw := []columnar.Batch{cap: child_batches.len}
	defer {
		free_batch_slice(mut child_batches)
		for i in 0 .. raw.len {
			raw[i].destroy()
		}
		if raw.cap > 0 {
			unsafe { (&array(&raw)).free() }
		}
	}
	mut rows_out := u64(0)
	for i in 0 .. child_batches.len {
		check_ctx_ready(&ctx)!
		fb, has := exec_filter_batch(unsafe { &child_batches[i] }, node.preds, p.cfg.semantics)!
		if has {
			rows_out += u64(fb.row_count())
			raw << fb
		}
	}
	out := chunk_batches(raw, exec_cfg.batch_size)!
	return out, ExecStats{
		batches_in:        child_st.batches_in
		batches_out:       u64(out.len)
		rows_in:           child_st.rows_in
		rows_out:          rows_out
		peak_memory_bytes: child_st.peak_memory_bytes
		spilled_batches:   child_st.spilled_batches
		spilled_bytes:     child_st.spilled_bytes
	}
}

fn exec_node_project(mut ctx bctx.Context, p &Plan, node &PlanNode, exec_cfg ExecConfig) !([]columnar.Batch, ExecStats) {
	// Late materialization: when Project wraps Filter, evaluate the []u64 filter mask
	// on the input batch, zero-copy project only output columns, then compact only
	// surviving rows of the projected columns.
	if node.left >= 0 && p.nodes[node.left].kind == .node_filter {
		fnode := &p.nodes[node.left]
		mut child_batches, child_st := exec_plan_node(mut ctx, p, fnode.left, exec_cfg)!
		mut raw := []columnar.Batch{cap: child_batches.len}
		defer {
			free_batch_slice(mut child_batches)
			for i in 0 .. raw.len {
				raw[i].destroy()
			}
			if raw.cap > 0 {
				unsafe { (&array(&raw)).free() }
			}
		}
		mut rows_out := u64(0)
		for i in 0 .. child_batches.len {
			check_ctx_ready(&ctx)!
			mut mask_res := eval_filter_mask_words(fnode.preds, unsafe { &child_batches[i] },
				p.cfg.semantics)!
			if mask_res.selected > 0 {
				mut pb_slot := alloc_slot[columnar.Batch]() or {
					mask_res.destroy()
					return err
				}
				unsafe {
					*pb_slot = child_batches[i].project(node.proj_cols) or {
						free_slot(pb_slot)
						mask_res.destroy()
						return err
					}
				}
				comp := pb_slot.compact_mask(mask_res.words) or {
					pb_slot.destroy()
					free_slot(pb_slot)
					mask_res.destroy()
					return err
				}
				pb_slot.destroy()
				free_slot(pb_slot)
				rows_out += u64(comp.row_count())
				raw << comp
			}
			mask_res.destroy()
		}
		out := chunk_batches(raw, exec_cfg.batch_size)!
		return out, ExecStats{
			batches_in:        child_st.batches_in
			batches_out:       u64(out.len)
			rows_in:           child_st.rows_in
			rows_out:          rows_out
			peak_memory_bytes: child_st.peak_memory_bytes
			spilled_batches:   child_st.spilled_batches
			spilled_bytes:     child_st.spilled_bytes
		}
	}
	mut child_batches, child_st := exec_plan_node(mut ctx, p, node.left, exec_cfg)!
	mut out := []columnar.Batch{cap: child_batches.len}
	mut ok := false
	defer {
		free_batch_slice(mut child_batches)
		if !ok {
			for i in 0 .. out.len {
				out[i].destroy()
			}
			if out.cap > 0 {
				unsafe { (&array(&out)).free() }
			}
		}
	}
	for i in 0 .. child_batches.len {
		check_ctx_ready(&ctx)!
		out << child_batches[i].project(node.proj_cols)!
	}
	ok = true
	return out, ExecStats{
		batches_in:        child_st.batches_in
		batches_out:       u64(out.len)
		rows_in:           child_st.rows_in
		rows_out:          child_st.rows_out
		peak_memory_bytes: child_st.peak_memory_bytes
		spilled_batches:   child_st.spilled_batches
		spilled_bytes:     child_st.spilled_bytes
	}
}

fn exec_node_project_exprs(mut ctx bctx.Context, p &Plan, node &PlanNode, exec_cfg ExecConfig) !([]columnar.Batch, ExecStats) {
	mut child_batches, child_st := exec_plan_node(mut ctx, p, node.left, exec_cfg)!
	mut out := []columnar.Batch{cap: child_batches.len}
	mut ok := false
	defer {
		free_batch_slice(mut child_batches)
		if !ok {
			for i in 0 .. out.len {
				out[i].destroy()
			}
			if out.cap > 0 {
				unsafe { (&array(&out)).free() }
			}
		}
	}
	for i in 0 .. child_batches.len {
		check_ctx_ready(&ctx)!
		out << exec_project_exprs_batch(unsafe { &child_batches[i] }, node.proj_exprs,
			&node.out_schema, p.cfg.semantics)!
	}
	ok = true
	return out, ExecStats{
		batches_in:        child_st.batches_in
		batches_out:       u64(out.len)
		rows_in:           child_st.rows_in
		rows_out:          child_st.rows_out
		peak_memory_bytes: child_st.peak_memory_bytes
		spilled_batches:   child_st.spilled_batches
		spilled_bytes:     child_st.spilled_bytes
	}
}

fn exec_node_limit(mut ctx bctx.Context, p &Plan, node &PlanNode, exec_cfg ExecConfig) !([]columnar.Batch, ExecStats) {
	if node.topn_enabled && node.left >= 0 && p.nodes[node.left].kind == .node_sort {
		snode := &p.nodes[node.left]
		mut child_batches, child_st := exec_plan_node(mut ctx, p, snode.left, exec_cfg)!
		defer {
			free_batch_slice(mut child_batches)
		}
		in_schema := &p.nodes[snode.left].out_schema
		out, tst := exec_topn_batches(mut ctx, child_batches, in_schema, snode.sort_keys,
			node.limit_offset, node.limit_count, p.cfg.semantics, exec_cfg)!
		return out, merge_stats(ExecStats{
			batches_in:        child_st.batches_in
			rows_in:           child_st.rows_in
			peak_memory_bytes: child_st.peak_memory_bytes
			spilled_batches:   child_st.spilled_batches
			spilled_bytes:     child_st.spilled_bytes
		}, tst)
	}
	mut child_batches, child_st := exec_plan_node(mut ctx, p, node.left, exec_cfg)!
	mut raw := []columnar.Batch{cap: child_batches.len}
	defer {
		free_batch_slice(mut child_batches)
		for i in 0 .. raw.len {
			raw[i].destroy()
		}
		if raw.cap > 0 {
			unsafe { (&array(&raw)).free() }
		}
	}
	mut skip := node.limit_offset
	mut rem := node.limit_count
	mut rows_out := u64(0)
	for i in 0 .. child_batches.len {
		if rem == 0 {
			break
		}
		rc := child_batches[i].row_count()
		if skip >= rc {
			skip -= rc
			continue
		}
		start := skip
		skip = 0
		avail := rc - start
		take := if avail < rem { avail } else { rem }
		if take > 0 {
			raw << child_batches[i].slice(start, take)!
			rem -= take
			rows_out += u64(take)
		}
	}
	out := chunk_batches(raw, exec_cfg.batch_size)!
	return out, ExecStats{
		batches_in:        child_st.batches_in
		batches_out:       u64(out.len)
		rows_in:           child_st.rows_in
		rows_out:          rows_out
		peak_memory_bytes: child_st.peak_memory_bytes
		spilled_batches:   child_st.spilled_batches
		spilled_bytes:     child_st.spilled_bytes
	}
}

fn exec_plan_node(mut ctx bctx.Context, p &Plan, idx int, exec_cfg ExecConfig) !([]columnar.Batch, ExecStats) {
	check_ctx_ready(&ctx)!
	if idx < 0 || idx >= p.nodes.len {
		return errors.new_literal(err_uninitialized, .invalid_input, 'invalid plan node index')
	}
	node := &p.nodes[idx]
	sem := p.cfg.semantics

	match node.kind {
		.node_scan_batch {
			return exec_node_scan_batch(mut ctx, node, exec_cfg)
		}
		.node_scan_source {
			return exec_node_scan_source(mut ctx, node, exec_cfg)
		}
		.node_filter {
			return exec_node_filter(mut ctx, p, node, exec_cfg)
		}
		.node_project {
			return exec_node_project(mut ctx, p, node, exec_cfg)
		}
		.node_project_exprs {
			return exec_node_project_exprs(mut ctx, p, node, exec_cfg)
		}
		.node_aggregate {
			mut child_batches, child_st := exec_plan_node(mut ctx, p, node.left, exec_cfg)!
			defer {
				free_batch_slice(mut child_batches)
			}
			in_schema := &p.nodes[node.left].out_schema
			out, agg_st := exec_hash_aggregate(mut ctx, child_batches, in_schema, node.agg_keys,
				node.agg_specs, &node.out_schema, sem, exec_cfg)!
			return out, merge_stats(ExecStats{
				batches_in:        child_st.batches_in
				rows_in:           child_st.rows_in
				peak_memory_bytes: child_st.peak_memory_bytes
				spilled_batches:   child_st.spilled_batches
				spilled_bytes:     child_st.spilled_bytes
			}, agg_st)
		}
		.node_join {
			mut left_batches, lst := exec_plan_node(mut ctx, p, node.left, exec_cfg)!
			defer {
				free_batch_slice(mut left_batches)
			}
			mut right_batches, rst := exec_plan_node(mut ctx, p, node.right, exec_cfg)!
			defer {
				free_batch_slice(mut right_batches)
			}
			ls := &p.nodes[node.left].out_schema
			rs := &p.nodes[node.right].out_schema
			out, jst := exec_hash_join(mut ctx, left_batches, ls, right_batches, rs,
				node.join_cfg, &node.out_schema, sem, exec_cfg)!
			mut combined := merge_stats(lst, rst)
			return out, merge_stats(ExecStats{
				batches_in:        combined.batches_in
				rows_in:           combined.rows_in
				peak_memory_bytes: combined.peak_memory_bytes
				spilled_batches:   combined.spilled_batches
				spilled_bytes:     combined.spilled_bytes
			}, jst)
		}
		.node_sort {
			mut child_batches, child_st := exec_plan_node(mut ctx, p, node.left, exec_cfg)!
			defer {
				free_batch_slice(mut child_batches)
			}
			in_schema := &p.nodes[node.left].out_schema
			out, sst := exec_sort_batches(mut ctx, child_batches, in_schema, node.sort_keys,
				sem, exec_cfg)!
			return out, merge_stats(ExecStats{
				batches_in:        child_st.batches_in
				rows_in:           child_st.rows_in
				peak_memory_bytes: child_st.peak_memory_bytes
				spilled_batches:   child_st.spilled_batches
				spilled_bytes:     child_st.spilled_bytes
			}, sst)
		}
		.node_limit {
			return exec_node_limit(mut ctx, p, node, exec_cfg)
		}
	}
}

// execute opens a bounded-batch BatchCursor for plan obeying ctx cancellation and cfg.
pub fn (p &Plan) execute(mut ctx bctx.Context, cfg ExecConfig) !BatchCursor {
	cfg.validate()!
	check_ctx_ready(&ctx)!
	if !p.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized plan')
	}
	if p.has_unbound_schema {
		return errors.new_literal(err_invalid_config, .invalid_input, 'scan_schema plan requires open_pull with SourceRef')
	}
	if p.has_source && p.source_used {
		return errors.new_literal(err_closed, .closed, 'scan_source plan already executed')
	}
	if p.has_source {
		mut mp := unsafe { &Plan(p) }
		mp.source_used = true
	}
	batches, st := exec_plan_node(mut ctx, p, p.root_idx, cfg)!
	return BatchCursor{
		batches:     batches
		cursor_idx:  0
		closed:      false
		eos:         batches.len == 0
		initialized: true
		st:          st
	}
}

// collect executes plan and concatenates all output rows into a single columnar.Batch.
pub fn (p &Plan) collect(mut ctx bctx.Context, cfg ExecConfig) !columnar.Batch {
	mut cur := p.execute(mut ctx, cfg)!
	mut out_s := alloc_slot[schema.Schema]()!
	unsafe {
		*out_s = p.output_schema() or {
			cur.destroy()
			free_slot(out_s)
			return err
		}
	}
	mut collected := []columnar.Batch{cap: 8}
	defer {
		cur.destroy()
		out_s.destroy()
		free_slot(out_s)
		for i in 0 .. collected.len {
			collected[i].destroy()
		}
		if collected.cap > 0 {
			unsafe { (&array(&collected)).free() }
		}
	}
	for {
		b, ok := cur.next(mut ctx)!
		if !ok {
			break
		}
		append_batch_owned(mut collected, b)
	}
	nan_col := make_col_nan_policy(p.cfg.semantics.nan_policy)
	return concat_batches_with_schema(collected, out_s, nan_col)
}

// next pulls the next bounded columnar.Batch (0 < rows <= batch_size).
// Returns (Batch{}, false) on clean EOS; returns err_closed after close() and
// err_uninitialized on zero-value BatchCursor{}.
pub fn (mut c BatchCursor) next(mut ctx bctx.Context) !(columnar.Batch, bool) {
	if !c.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized cursor')
	}
	if c.closed {
		return errors.new_literal(err_closed, .closed, 'cursor is closed')
	}
	check_ctx_ready(&ctx)!
	if c.eos || c.cursor_idx >= c.batches.len {
		c.eos = true
		return columnar.Batch{}, false
	}
	b := c.batches[c.cursor_idx]
	c.batches[c.cursor_idx] = columnar.Batch{}
	c.cursor_idx++
	if c.cursor_idx >= c.batches.len {
		c.eos = true
	}
	return b, true
}

// stats returns execution counters observed by c so far.
pub fn (c &BatchCursor) stats() ExecStats {
	return c.st
}

// is_closed reports whether c has been explicitly closed or is uninitialized.
pub fn (c &BatchCursor) is_closed() bool {
	return c.closed || !c.initialized
}

// close releases execution buffers and temporary spill files idempotently, marking c closed.
pub fn (mut c BatchCursor) close() {
	if !c.initialized || c.closed {
		return
	}
	free_batch_slice(mut c.batches)
	c.batches = []columnar.Batch{}
	c.closed = true
}

// destroy is an idempotent alias for close() for defer symmetry under -gc none.
pub fn (mut c BatchCursor) destroy() {
	c.close()
}
