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
	mut active := []bool{len: rc, init: true}
	defer {
		unsafe { active.free() }
	}
	for pi in 0 .. preds.len {
		mut res := eval_expr_active(&preds[pi], b, sem, active)!
		bv := res.bool_column_at(0) or {
			res.destroy()
			return err
		}
		for r in 0 .. rc {
			if active[r] {
				v, valid := bv.at(r) or {
					res.destroy()
					return err
				}
				active[r] = valid && v
			}
		}
		res.destroy()
	}
	mut sel_idx := []int{cap: rc}
	defer {
		if sel_idx.cap > 0 {
			unsafe { sel_idx.free() }
		}
	}
	for r in 0 .. rc {
		if active[r] {
			sel_idx << r
		}
	}
	if sel_idx.len == 0 {
		return columnar.Batch{}, false
	}
	mut sel := alloc_slot[columnar.Selection]()!
	unsafe {
		*sel = columnar.new_selection(sel_idx, rc, .preserve_order) or {
			free_slot(sel)
			return err
		}
	}
	out_b := sel.compact(b, .preserve_order) or {
		sel.destroy()
		free_slot(sel)
		return err
	}
	sel.destroy()
	free_slot(sel)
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

fn compare_sort_key_rows(batch &columnar.Batch, col_idx int, kind schema.FieldKind, ra int, rb int, key SortKey, sem PlanSemantics) !int {
	mut a_null := false
	mut b_null := false
	mut cmp := 0
	match kind {
		.bool_t {
			bv := batch.bool_column_at(col_idx)!
			va, ok_a := bv.at(ra)!
			vb, ok_b := bv.at(rb)!
			a_null = !ok_a
			b_null = !ok_b
			if ok_a && ok_b {
				if va != vb {
					cmp = if !va && vb { -1 } else { 1 }
				}
			}
		}
		.i8_t {
			cv := batch.column_at[i8](col_idx)!
			va, ok_a := cv.at(ra)!
			vb, ok_b := cv.at(rb)!
			a_null = !ok_a
			b_null = !ok_b
			if ok_a && ok_b {
				cmp = if va < vb {
					-1
				} else if va > vb {
					1
				} else {
					0
				}
			}
		}
		.i16_t {
			cv := batch.column_at[i16](col_idx)!
			va, ok_a := cv.at(ra)!
			vb, ok_b := cv.at(rb)!
			a_null = !ok_a
			b_null = !ok_b
			if ok_a && ok_b {
				cmp = if va < vb {
					-1
				} else if va > vb {
					1
				} else {
					0
				}
			}
		}
		.i32_t {
			cv := batch.column_at[i32](col_idx)!
			va, ok_a := cv.at(ra)!
			vb, ok_b := cv.at(rb)!
			a_null = !ok_a
			b_null = !ok_b
			if ok_a && ok_b {
				cmp = if va < vb {
					-1
				} else if va > vb {
					1
				} else {
					0
				}
			}
		}
		.i64_t {
			cv := batch.column_at[i64](col_idx)!
			va, ok_a := cv.at(ra)!
			vb, ok_b := cv.at(rb)!
			a_null = !ok_a
			b_null = !ok_b
			if ok_a && ok_b {
				cmp = if va < vb {
					-1
				} else if va > vb {
					1
				} else {
					0
				}
			}
		}
		.u8_t {
			cv := batch.column_at[u8](col_idx)!
			va, ok_a := cv.at(ra)!
			vb, ok_b := cv.at(rb)!
			a_null = !ok_a
			b_null = !ok_b
			if ok_a && ok_b {
				cmp = if va < vb {
					-1
				} else if va > vb {
					1
				} else {
					0
				}
			}
		}
		.u16_t {
			cv := batch.column_at[u16](col_idx)!
			va, ok_a := cv.at(ra)!
			vb, ok_b := cv.at(rb)!
			a_null = !ok_a
			b_null = !ok_b
			if ok_a && ok_b {
				cmp = if va < vb {
					-1
				} else if va > vb {
					1
				} else {
					0
				}
			}
		}
		.u32_t {
			cv := batch.column_at[u32](col_idx)!
			va, ok_a := cv.at(ra)!
			vb, ok_b := cv.at(rb)!
			a_null = !ok_a
			b_null = !ok_b
			if ok_a && ok_b {
				cmp = if va < vb {
					-1
				} else if va > vb {
					1
				} else {
					0
				}
			}
		}
		.u64_t {
			cv := batch.column_at[u64](col_idx)!
			va, ok_a := cv.at(ra)!
			vb, ok_b := cv.at(rb)!
			a_null = !ok_a
			b_null = !ok_b
			if ok_a && ok_b {
				cmp = if va < vb {
					-1
				} else if va > vb {
					1
				} else {
					0
				}
			}
		}
		.f32_t {
			cv := batch.column_at[f32](col_idx)!
			va, ok_a := cv.at(ra)!
			vb, ok_b := cv.at(rb)!
			a_null = !ok_a
			b_null = !ok_b
			if ok_a && ok_b {
				if sem.nan_policy == .reject_nan && (!is_finite_f32(va) || !is_finite_f32(vb)) {
					return errors.new_literal(err_non_finite, .invalid_input, 'non-finite f32 in sort')
				}
				cmp = compare_f64_total(f64(va), f64(vb))
			}
		}
		.f64_t {
			cv := batch.column_at[f64](col_idx)!
			va, ok_a := cv.at(ra)!
			vb, ok_b := cv.at(rb)!
			a_null = !ok_a
			b_null = !ok_b
			if ok_a && ok_b {
				if sem.nan_policy == .reject_nan && (!is_finite_f64(va) || !is_finite_f64(vb)) {
					return errors.new_literal(err_non_finite, .invalid_input, 'non-finite f64 in sort')
				}
				cmp = compare_f64_total(va, vb)
			}
		}
		.string_t {
			sv := batch.string_column_at(col_idx)!
			ta, ok_a := sv.at(ra)!
			tb, ok_b := sv.at(rb)!
			a_null = !ok_a
			b_null = !ok_b
			if ok_a && ok_b {
				cmp = ta.compare_lex(tb)
			}
		}
		else {
			return errors.new_literal(err_type_mismatch, .invalid_input, 'unsupported sort column kind')
		}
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

fn compare_sort_rows(batch &columnar.Batch, col_indices []int, col_kinds []schema.FieldKind, ra int, rb int, keys []SortKey, sem PlanSemantics) !int {
	for ki in 0 .. keys.len {
		c := compare_sort_key_rows(batch, col_indices[ki], col_kinds[ki], ra, rb, keys[ki],
			sem)!
		if c != 0 {
			return c
		}
	}
	return 0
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
	mut col_indices := []int{cap: keys.len}
	mut col_kinds := []schema.FieldKind{cap: keys.len}
	mut indices := []int{len: n}
	mut scratch := []int{len: n}
	defer {
		all_b.destroy()
		free_slot(all_b)
		if col_indices.cap > 0 {
			unsafe { col_indices.free() }
		}
		if col_kinds.cap > 0 {
			unsafe { col_kinds.free() }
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
		col_indices << ci
		col_kinds << ck
	}
	// Pre-check finite floats under .reject_nan even for single-row batches.
	if sem.nan_policy == .reject_nan {
		for ki in 0 .. keys.len {
			if col_kinds[ki] == .f64_t {
				cv := all_b.column_at[f64](col_indices[ki])!
				for r in 0 .. n {
					v, ok := cv.at(r)!
					if ok && !is_finite_f64(v) {
						return errors.new_literal(err_non_finite, .invalid_input, 'non-finite f64 in sort')
					}
				}
			} else if col_kinds[ki] == .f32_t {
				cv := all_b.column_at[f32](col_indices[ki])!
				for r in 0 .. n {
					v, ok := cv.at(r)!
					if ok && !is_finite_f32(v) {
						return errors.new_literal(err_non_finite, .invalid_input, 'non-finite f32 in sort')
					}
				}
			}
		}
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
				c := compare_sort_rows(all_b, col_indices, col_kinds, indices[l], indices[r],
					keys, sem)!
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
