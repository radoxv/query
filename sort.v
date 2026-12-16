module query

import base.context as bctx
import base.errors
import codec.schema
import query.columnar

const ext_sort_max_fan_in = 64

struct ExtSortRun {
mut:
	frame_ids []int
}

fn destroy_ext_sort_run(mut r ExtSortRun) {
	if r.frame_ids.cap > 0 {
		unsafe { r.frame_ids.free() }
	}
	r = ExtSortRun{}
}

fn destroy_ext_sort_runs(mut runs []ExtSortRun) {
	for i in 0 .. runs.len {
		destroy_ext_sort_run(mut runs[i])
	}
	if runs.cap > 0 {
		unsafe { (&array(&runs)).free() }
	}
	runs = []ExtSortRun{}
}

fn append_ext_sort_run(mut runs []ExtSortRun, r ExtSortRun) {
	if runs.len >= runs.cap {
		new_cap := if runs.cap == 0 { 8 } else { runs.cap * 2 }
		mut next := []ExtSortRun{cap: new_cap}
		for i in 0 .. runs.len {
			next << runs[i]
		}
		if runs.cap > 0 {
			unsafe { (&array(&runs)).free() }
		}
		unsafe {
			runs = next
		}
	}
	runs << r
}

fn append_int_owned(mut dst []int, v int) {
	if dst.len >= dst.cap {
		new_cap := if dst.cap == 0 { 8 } else { dst.cap * 2 }
		mut next := []int{cap: new_cap}
		for i in 0 .. dst.len {
			next << dst[i]
		}
		if dst.cap > 0 {
			unsafe { dst.free() }
		}
		unsafe {
			dst = next
		}
	}
	dst << v
}

fn clone_sort_keys_owned(keys []SortKey) []SortKey {
	mut out := []SortKey{cap: keys.len}
	for k in keys {
		out << SortKey{
			column:    clone_owned_str(k.column)
			direction: k.direction
			nulls:     k.nulls
		}
	}
	return out
}

fn destroy_sort_keys_owned(mut keys []SortKey) {
	for i in 0 .. keys.len {
		if keys[i].column.len > 0 {
			unsafe { keys[i].column.free() }
		}
	}
	if keys.cap > 0 {
		unsafe { (&array(&keys)).free() }
	}
	keys = []SortKey{}
}

fn validate_non_finite_batch_float_cols(b &columnar.Batch, s &schema.Schema) ! {
	rc := b.row_count()
	if rc == 0 {
		return
	}
	cols := s.field_count()
	for ci in 0 .. cols {
		fv := s.field_at(ci)!
		if fv.kind == .f64_t {
			cv := b.column_at[f64](ci)!
			for r := 0; r < rc; r++ {
				if v := cv.value(r) {
					if !is_finite_f64(v) {
						return errors.new_literal(err_non_finite, .invalid_input, 'non-finite f64 in sort')
					}
				}
			}
		} else if fv.kind == .f32_t {
			cv := b.column_at[f32](ci)!
			for r := 0; r < rc; r++ {
				if v := cv.value(r) {
					if !is_finite_f32(v) {
						return errors.new_literal(err_non_finite, .invalid_input, 'non-finite f32 in sort')
					}
				}
			}
		}
	}
}

fn sort_indices_stable(mut ctx bctx.Context, views []SortKeyView, keys []SortKey, n int, mut indices []int, mut scratch []int) ! {
	for i := 0; i < n; i++ {
		indices[i] = i
	}
	mut width := 1
	for width < n {
		check_ctx_ready(&ctx)!
		mut i := 0
		for i < n {
			left := i
			mid := if n - i > width { i + width } else { n }
			right := if n - mid > width { mid + width } else { n }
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
			for p := left; p < right; p++ {
				indices[p] = scratch[p]
			}
			i = right
		}
		if width >= n - width {
			break
		}
		width *= 2
	}
}

fn build_indexed_chunk_batch(views []TopNOutColView, indices []int, start int, count int, s &schema.Schema, nan_pol columnar.NaNPolicy) !columnar.Batch {
	mut sum_sbytes := u64(0)
	for ci in 0 .. views.len {
		if views[ci].kind == .string_t {
			for i := 0; i < count; i++ {
				ts, valid := views[ci].col_str.at(indices[start + i])!
				if valid {
					sum_sbytes += u64(ts.len())
				}
			}
		} else if views[ci].kind == .bytes_t {
			for i := 0; i < count; i++ {
				v, valid := views[ci].col_bytes.at(indices[start + i])!
				if valid {
					sum_sbytes += u64(v.len())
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
	max_r := if count > 0 { count } else { 1 }
	mut bb := alloc_slot[columnar.BatchBuilder]()!
	unsafe {
		*bb = columnar.new_batch_builder(s, columnar.BatchConfig{
			max_rows:         max_r
			max_string_bytes: max_sbytes
			nan_policy:       nan_pol
		}) or {
			free_slot(bb)
			return err
		}
	}
	for i := 0; i < count; i++ {
		copy_row_views_into_builder(views, indices[start + i], mut bb, 0) or {
			bb.destroy()
			free_slot(bb)
			return err
		}
	}
	res := bb.finish() or {
		bb.destroy()
		free_slot(bb)
		return err
	}
	bb.destroy()
	free_slot(bb)
	return res
}

fn estimate_batch_logical_bytes(b &columnar.Batch, col_kinds []schema.FieldKind) !u64 {
	rc := b.row_count()
	if rc == 0 {
		return 0
	}
	vbytes := (u64(rc) + 7) / 8
	mut total := u64(0)
	for ci in 0 .. col_kinds.len {
		ck := col_kinds[ci]
		if ck == .bool_t {
			total = checked_add_u64(total, vbytes + vbytes)!
		} else if ck == .string_t {
			sv := b.string_column_at(ci)!
			mut var_b := u64(0)
			for r := 0; r < rc; r++ {
				if ts := sv.value(r) {
					var_b = checked_add_u64(var_b, u64(ts.len()))!
				}
			}
			off_b := checked_mul_u64(u64(rc + 1), u64(sizeof(i32)))!
			total = checked_add_u64(total, checked_add_u64(off_b, checked_add_u64(var_b,
				vbytes)!)!)!
		} else if ck == .bytes_t {
			bv := b.bytes_column_at(ci)!
			mut var_b := u64(0)
			for r := 0; r < rc; r++ {
				if v := bv.value(r) {
					var_b = checked_add_u64(var_b, u64(v.len()))!
				}
			}
			off_b := checked_mul_u64(u64(rc + 1), u64(sizeof(i32)))!
			total = checked_add_u64(total, checked_add_u64(off_b, checked_add_u64(var_b,
				vbytes)!)!)!
		} else {
			es := kind_fixed_bytes_est(ck)
			col_b := checked_mul_u64(u64(rc), es)!
			total = checked_add_u64(total, checked_add_u64(col_b, vbytes)!)!
		}
	}
	return total
}

fn compute_sort_mem(data_bytes u64, rows int) !u64 {
	idx_bytes := checked_mul_u64(u64(rows), u64(sizeof(int)) * 2)!
	m0 := checked_add_u64(data_bytes, idx_bytes)!
	return checked_add_u64(m0, u64(64))
}

fn compute_merge_chunk_rows(bpr u64, budget u64, batch_size int) int {
	safe_bpr := if bpr > 0 { bpr } else { u64(16) }
	// Reserve 1/4 budget for output chunk and spread remaining across up to 8-16 active run chunks.
	in_budget := budget - budget / 4
	per_run := in_budget / 8
	mut rows := if per_run >= safe_bpr { int(per_run / safe_bpr) } else { 1 }
	if rows < 1 {
		rows = 1
	}
	if rows > batch_size {
		rows = batch_size
	}
	if rows > 4096 {
		rows = 4096
	}
	return rows
}

fn fixed_bytes_per_row(col_kinds []schema.FieldKind) u64 {
	mut total := u64(0)
	for ck in col_kinds {
		if ck == .bool_t {
			total += 1
		} else if ck in [.string_t, .bytes_t] {
			total += u64(sizeof(i32)) + 1
		} else {
			total += kind_fixed_bytes_est(ck) + 1
		}
	}
	return if total > 0 { total } else { u64(1) }
}

fn indexed_row_var_bytes(views []TopNOutColView, row int) !u64 {
	mut total := u64(0)
	for ci in 0 .. views.len {
		if views[ci].kind == .string_t {
			ts, valid := views[ci].col_str.at(row)!
			if valid {
				total = checked_add_u64(total, u64(ts.len()))!
			}
		} else if views[ci].kind == .bytes_t {
			v, valid := views[ci].col_bytes.at(row)!
			if valid {
				total = checked_add_u64(total, u64(v.len()))!
			}
		}
	}
	return total
}

fn spill_sorted_run_from_batches(mut ctx bctx.Context, mut run_batches []columnar.Batch, s &schema.Schema, keys []SortKey, key_indices []int, key_kinds []schema.FieldKind, col_kinds []schema.FieldKind, nan_col columnar.NaNPolicy, chunk_rows int, budget u64, mut spill SpillStore, mut max_chunk_bytes &u64, mut peak_mem &u64) !ExtSortRun {
	mut run_b := alloc_slot[columnar.Batch]()!
	unsafe {
		*run_b = concat_batches_with_schema(run_batches, s, nan_col) or {
			free_slot(run_b)
			return err
		}
	}
	free_batch_slice(mut run_batches)
	run_batches = []columnar.Batch{}

	n := run_b.row_count()
	if n == 0 {
		run_b.destroy()
		free_slot(run_b)
		return ExtSortRun{}
	}
	rmem := compute_sort_mem(run_b.size_bytes(), n) or {
		run_b.destroy()
		free_slot(run_b)
		return err
	}
	if rmem > budget {
		run_b.destroy()
		free_slot(run_b)
		return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'external sort run exceeds memory_budget_bytes')
	}
	if rmem > unsafe { *peak_mem } {
		unsafe {
			*peak_mem = rmem
		}
	}

	mut key_views := []SortKeyView{cap: keys.len}
	mut out_views := []TopNOutColView{}
	mut indices := []int{len: n, cap: n}
	mut scratch := []int{len: n, cap: n}
	defer {
		run_b.destroy()
		free_slot(run_b)
		if key_views.cap > 0 {
			unsafe { key_views.free() }
		}
		if out_views.cap > 0 {
			unsafe { out_views.free() }
		}
		if indices.cap > 0 {
			unsafe { indices.free() }
		}
		if scratch.cap > 0 {
			unsafe { scratch.free() }
		}
	}
	for ki in 0 .. keys.len {
		key_views << resolve_sort_key_view(run_b, key_indices[ki], key_kinds[ki])!
	}
	sort_indices_stable(mut ctx, key_views, keys, n, mut indices, mut scratch)!
	out_views = resolve_batch_out_views(run_b, col_kinds)!

	// Bound each spilled run chunk by BOTH row count AND a byte target (budget / 6) so
	// skewed row widths (e.g., narrow rows followed by wide strings) still fit >= 2-way merge.
	fixed_bpr := fixed_bytes_per_row(col_kinds)
	mut has_var := false
	for ck in col_kinds {
		if ck in [.string_t, .bytes_t] {
			has_var = true
			break
		}
	}
	chunk_byte_target := if budget / 6 > 64 { budget / 6 } else { u64(64) }
	mut frame_ids := []int{cap: ceil_div_pos(n, chunk_rows)}
	mut ok := false
	defer {
		if !ok && frame_ids.cap > 0 {
			unsafe { frame_ids.free() }
		}
	}
	mut off := 0
	for off < n {
		check_ctx_ready(&ctx)!
		rem := n - off
		max_take := if rem < chunk_rows { rem } else { chunk_rows }
		mut take := 0
		mut cur_bytes := u64(col_kinds.len) * u64(sizeof(i32))
		for take < max_take {
			vb := if has_var {
				indexed_row_var_bytes(out_views, indices[off + take])!
			} else {
				u64(0)
			}
			row_b := checked_add_u64(fixed_bpr, vb)!
			if take > 0 && (row_b > chunk_byte_target || cur_bytes > chunk_byte_target - row_b) {
				break
			}
			cur_bytes = checked_add_u64(cur_bytes, row_b)!
			take++
		}
		if take == 0 {
			take = 1
		}
		mut cb := alloc_slot[columnar.Batch]()!
		unsafe {
			*cb = build_indexed_chunk_batch(out_views, indices, off, take, s, nan_col) or {
				free_slot(cb)
				return err
			}
		}
		cbytes := cb.size_bytes()
		if cbytes > unsafe { *max_chunk_bytes } {
			unsafe {
				*max_chunk_bytes = cbytes
			}
		}
		fid := spill.spill_batch(cb) or {
			cb.destroy()
			free_slot(cb)
			return err
		}
		cb.destroy()
		free_slot(cb)
		append_int_owned(mut frame_ids, fid)
		off += take
	}
	ok = true
	return ExtSortRun{
		frame_ids: frame_ids
	}
}

struct ExtSortMergeState {
mut:
	spill           SpillStore
	owns_spill      bool
	runs            []ExtSortRun
	run_frame_pos   []int
	active_batches  []columnar.Batch
	active_row      []int
	active_rows     []int
	active_has      []bool
	key_views       []SortKeyView
	out_views       []TopNOutColView
	tree            []int
	tree_leaves     int
	k               int
	n_keys          int
	n_cols          int
	keys            []SortKey
	key_indices     []int
	key_kinds       []schema.FieldKind
	col_kinds       []schema.FieldKind
	out_schema      schema.Schema
	nan_col         columnar.NaNPolicy
	has_varwidth    bool
	batch_size      int
	budget_bytes    u64
	max_chunk_bytes u64
	active_mem      u64
	peak_mem        u64
	done            bool
}

fn destroy_ext_sort_merge_state(mut st ExtSortMergeState) {
	for i in 0 .. st.active_batches.len {
		st.active_batches[i].destroy()
	}
	if st.active_batches.cap > 0 {
		unsafe { (&array(&st.active_batches)).free() }
	}
	if st.run_frame_pos.cap > 0 {
		unsafe { st.run_frame_pos.free() }
	}
	if st.active_row.cap > 0 {
		unsafe { st.active_row.free() }
	}
	if st.active_rows.cap > 0 {
		unsafe { st.active_rows.free() }
	}
	if st.active_has.cap > 0 {
		unsafe { st.active_has.free() }
	}
	if st.key_views.cap > 0 {
		unsafe { st.key_views.free() }
	}
	if st.out_views.cap > 0 {
		unsafe { st.out_views.free() }
	}
	if st.tree.cap > 0 {
		unsafe { st.tree.free() }
	}
	if st.key_indices.cap > 0 {
		unsafe { st.key_indices.free() }
	}
	if st.key_kinds.cap > 0 {
		unsafe { st.key_kinds.free() }
	}
	if st.col_kinds.cap > 0 {
		unsafe { st.col_kinds.free() }
	}
	destroy_sort_keys_owned(mut st.keys)
	destroy_ext_sort_runs(mut st.runs)
	st.out_schema.destroy()
	if st.owns_spill {
		st.spill.destroy()
	}
	st = ExtSortMergeState{}
}

fn ext_sort_run_less(st &ExtSortMergeState, a int, b int) bool {
	a_live := a < st.k && st.active_has[a]
	b_live := b < st.k && st.active_has[b]
	if a_live && !b_live {
		return true
	}
	if !a_live && b_live {
		return false
	}
	if !a_live && !b_live {
		return a < b
	}
	base_a := a * st.n_keys
	base_b := b * st.n_keys
	ra := st.active_row[a]
	rb := st.active_row[b]
	for ki := 0; ki < st.n_keys; ki++ {
		c := compare_sort_key_views(&st.key_views[base_a + ki], ra, &st.key_views[base_b + ki],
			rb, st.keys[ki])
		if c != 0 {
			return c < 0
		}
	}
	// Tie-break strictly by run arrival index to guarantee 100% stable merge sort.
	return a < b
}

fn ext_sort_load_next_chunk_for_run(mut st ExtSortMergeState, spill &SpillStore, run_idx int) ! {
	if st.active_has[run_idx] {
		old_sz := st.active_batches[run_idx].size_bytes()
		if st.active_mem >= old_sz {
			st.active_mem -= old_sz
		} else {
			st.active_mem = 0
		}
		st.active_batches[run_idx].destroy()
		st.active_batches[run_idx] = columnar.Batch{}
		st.active_has[run_idx] = false
	}
	for st.run_frame_pos[run_idx] < st.runs[run_idx].frame_ids.len {
		fid := st.runs[run_idx].frame_ids[st.run_frame_pos[run_idx]]
		st.run_frame_pos[run_idx]++
		mut b := spill.read_batch(fid, st.nan_col)!
		if b.row_count() == 0 {
			b.destroy()
			continue
		}
		b_sz := b.size_bytes()
		tree_bytes := u64(st.tree.len) * u64(sizeof(int))
		next_active := checked_add_u64(st.active_mem, b_sz) or {
			b.destroy()
			return err
		}
		total_with_tree := checked_add_u64(next_active, tree_bytes) or {
			b.destroy()
			return err
		}
		if total_with_tree > st.budget_bytes {
			b.destroy()
			return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'external sort active merge chunks exceed memory_budget_bytes')
		}
		st.active_batches[run_idx] = b
		st.active_row[run_idx] = 0
		st.active_rows[run_idx] = b.row_count()
		st.active_has[run_idx] = true
		st.active_mem = next_active
		if b_sz > st.max_chunk_bytes {
			st.max_chunk_bytes = b_sz
		}
		if total_with_tree > st.peak_mem {
			st.peak_mem = total_with_tree
		}
		kbase := run_idx * st.n_keys
		for ki := 0; ki < st.n_keys; ki++ {
			st.key_views[kbase + ki] = resolve_sort_key_view(&st.active_batches[run_idx],
				st.key_indices[ki], st.key_kinds[ki])!
		}
		obase := run_idx * st.n_cols
		for ci := 0; ci < st.n_cols; ci++ {
			st.out_views[obase + ci] = resolve_topn_out_col_view(&st.active_batches[run_idx],
				ci, st.col_kinds[ci])!
		}
		return
	}
}

fn ext_sort_init_merge_state(spill SpillStore, owns_spill bool, spill_ref &SpillStore, mut runs []ExtSortRun, s &schema.Schema, keys []SortKey, key_indices []int, key_kinds []schema.FieldKind, col_kinds []schema.FieldKind, nan_col columnar.NaNPolicy, batch_size int, budget_bytes u64, max_chunk_bytes u64) !&ExtSortMergeState {
	k := runs.len
	mut m := 1
	for m < k {
		m <<= 1
	}
	mut st := alloc_slot[ExtSortMergeState]() or {
		mut spill_cleanup := spill
		if owns_spill {
			spill_cleanup.destroy()
		}
		destroy_ext_sort_runs(mut runs)
		return err
	}
	mut ok := false
	defer {
		if !ok {
			destroy_ext_sort_merge_state(mut st)
			free_slot(st)
		}
	}
	st.spill = spill
	st.owns_spill = owns_spill
	st.runs = runs
	st.k = k
	st.n_keys = keys.len
	st.n_cols = col_kinds.len
	st.tree_leaves = m
	st.nan_col = nan_col
	st.batch_size = batch_size
	st.budget_bytes = budget_bytes
	st.max_chunk_bytes = max_chunk_bytes
	st.out_schema = clone_schema_exact(s)!
	st.keys = clone_sort_keys_owned(keys)
	st.key_indices = []int{len: key_indices.len, cap: key_indices.len}
	for i in 0 .. key_indices.len {
		st.key_indices[i] = key_indices[i]
	}
	st.key_kinds = []schema.FieldKind{len: key_kinds.len, cap: key_kinds.len}
	for i in 0 .. key_kinds.len {
		st.key_kinds[i] = key_kinds[i]
	}
	st.col_kinds = []schema.FieldKind{len: col_kinds.len, cap: col_kinds.len}
	for i in 0 .. col_kinds.len {
		st.col_kinds[i] = col_kinds[i]
		if col_kinds[i] in [.string_t, .bytes_t] {
			st.has_varwidth = true
		}
	}
	st.run_frame_pos = []int{len: k, cap: k}
	st.active_batches = []columnar.Batch{len: k, cap: k}
	st.active_row = []int{len: k, cap: k}
	st.active_rows = []int{len: k, cap: k}
	st.active_has = []bool{len: k, cap: k}
	st.key_views = []SortKeyView{len: k * st.n_keys, cap: k * st.n_keys}
	st.out_views = []TopNOutColView{len: k * st.n_cols, cap: k * st.n_cols}
	st.tree = []int{len: m * 2, cap: m * 2}

	active_spill := if owns_spill { &st.spill } else { spill_ref }
	for ri := 0; ri < k; ri++ {
		ext_sort_load_next_chunk_for_run(mut st, active_spill, ri)!
	}

	// Build power-of-2 tournament winner tree bottom-up (tree[1] holds minimum live run).
	for i := 0; i < m; i++ {
		st.tree[m + i] = i
	}
	for p := m - 1; p >= 1; p-- {
		l := st.tree[p * 2]
		r := st.tree[p * 2 + 1]
		st.tree[p] = if ext_sort_run_less(st, l, r) { l } else { r }
	}
	st.done = k == 0 || !st.active_has[st.tree[1]]
	ok = true
	return st
}

fn ext_sort_winner_row_var_bytes(st &ExtSortMergeState, run_idx int, row int) !u64 {
	if !st.has_varwidth {
		return 0
	}
	obase := run_idx * st.n_cols
	mut total := u64(0)
	for ci := 0; ci < st.n_cols; ci++ {
		ov := &st.out_views[obase + ci]
		if ov.kind == .string_t {
			ts, valid := ov.col_str.at(row)!
			if valid {
				total += u64(ts.len())
			}
		} else if ov.kind == .bytes_t {
			v, valid := ov.col_bytes.at(row)!
			if valid {
				total += u64(v.len())
			}
		}
	}
	return total
}

fn ext_sort_estimate_out_batch_bytes(col_kinds []schema.FieldKind, rows int, var_bytes u64) !u64 {
	if rows <= 0 {
		return 0
	}
	vbytes := (u64(rows) + 7) / 8
	mut fixed := u64(0)
	for ck in col_kinds {
		if ck == .bool_t {
			fixed = checked_add_u64(fixed, vbytes + vbytes)!
		} else if ck in [.string_t, .bytes_t] {
			off_b := checked_mul_u64(u64(rows + 1), u64(sizeof(i32)))!
			fixed = checked_add_u64(fixed, checked_add_u64(off_b, vbytes)!)!
		} else {
			col_b := checked_mul_u64(u64(rows), kind_fixed_bytes_est(ck))!
			fixed = checked_add_u64(fixed, checked_add_u64(col_b, vbytes)!)!
		}
	}
	return checked_add_u64(fixed, var_bytes)
}

fn ext_sort_worst_active_mem(st &ExtSortMergeState) !u64 {
	mut total := u64(0)
	for ri := 0; ri < st.k; ri++ {
		if !st.active_has[ri] {
			continue
		}
		cur_sz := st.active_batches[ri].size_bytes()
		has_more := st.run_frame_pos[ri] < st.runs[ri].frame_ids.len
		run_max := if has_more && st.max_chunk_bytes > cur_sz {
			st.max_chunk_bytes
		} else {
			cur_sz
		}
		total = checked_add_u64(total, run_max)!
	}
	return if total > st.active_mem { total } else { st.active_mem }
}

fn ext_sort_merge_next_batch(mut ctx bctx.Context, mut st ExtSortMergeState, spill_override &SpillStore, max_rows_out int, max_out_bytes u64) !(columnar.Batch, bool) {
	if st.done || st.k == 0 {
		return columnar.Batch{}, false
	}
	w0 := st.tree[1]
	if w0 >= st.k || !st.active_has[w0] {
		st.done = true
		return columnar.Batch{}, false
	}
	check_ctx_ready(&ctx)!
	spill_ptr := if st.owns_spill { &st.spill } else { spill_override }

	tree_bytes := u64(st.tree.len) * u64(sizeof(int))
	base_mem := checked_add_u64(st.active_mem, tree_bytes)!
	if base_mem >= st.budget_bytes {
		return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'external sort merge working memory exceeds memory_budget_bytes')
	}
	worst_active := ext_sort_worst_active_mem(st)!
	worst_base := checked_add_u64(worst_active, tree_bytes)!
	mut rem_budget := if worst_base < st.budget_bytes {
		st.budget_bytes - worst_base
	} else {
		st.budget_bytes - base_mem
	}
	if max_out_bytes > 0 && max_out_bytes < rem_budget {
		rem_budget = max_out_bytes
	}

	first_vb := ext_sort_winner_row_var_bytes(st, w0, st.active_row[w0])!
	first_row_est := ext_sort_estimate_out_batch_bytes(st.col_kinds, 1, first_vb)!
	if first_row_est > st.budget_bytes - base_mem {
		return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'external sort merge output row exceeds memory_budget_bytes')
	}
	if first_row_est > rem_budget {
		rem_budget = first_row_est
	}

	fixed_bpr := fixed_bytes_per_row(st.col_kinds)
	mut eff_max_rows := max_rows_out
	if eff_max_rows < 1 {
		eff_max_rows = 1
	}
	max_by_fixed := rem_budget / fixed_bpr
	if max_by_fixed == 0 {
		eff_max_rows = 1
	} else if u64(eff_max_rows) > max_by_fixed {
		eff_max_rows = int(max_by_fixed)
	}

	mut n_var_cols := u64(0)
	for ck in st.col_kinds {
		if ck in [.string_t, .bytes_t] {
			n_var_cols++
		}
	}
	mut var_cap := u64(1)
	if st.has_varwidth && n_var_cols > 0 {
		fixed_1 := ext_sort_estimate_out_batch_bytes(st.col_kinds, 1, 0)!
		var_headroom := if rem_budget > fixed_1 { rem_budget - fixed_1 } else { u64(0) }
		per_col_cap := var_headroom / n_var_cols
		var_cap = if first_vb > per_col_cap { first_vb } else { per_col_cap }
		if var_cap > 65536 && first_vb < 65536 {
			var_cap = 65536
		}
		if var_cap == 0 {
			var_cap = 1
		}
		if var_cap > u64(max_i32) {
			var_cap = u64(max_i32)
		}
	}

	mut bb := alloc_slot[columnar.BatchBuilder]()!
	unsafe {
		*bb = columnar.new_batch_builder(&st.out_schema, columnar.BatchConfig{
			max_rows:         eff_max_rows
			max_string_bytes: var_cap
			nan_policy:       st.nan_col
		}) or {
			free_slot(bb)
			return err
		}
	}
	mut ok := false
	defer {
		if !ok {
			bb.destroy()
			free_slot(bb)
		}
	}

	mut emitted := 0
	mut used_var_bytes := u64(0)
	mut cur_worst_active := worst_active
	for emitted < eff_max_rows {
		if (emitted & 1023) == 0 && emitted > 0 {
			check_ctx_ready(&ctx)!
		}
		w := st.tree[1]
		if w >= st.k || !st.active_has[w] {
			st.done = true
			break
		}
		row := st.active_row[w]
		rvb := if st.has_varwidth { ext_sort_winner_row_var_bytes(st, w, row)! } else { u64(0) }
		if emitted > 0 {
			if st.has_varwidth && (rvb > var_cap || used_var_bytes > var_cap - rvb) {
				break
			}
			cand_var := checked_add_u64(used_var_bytes, rvb)!
			cand_out := ext_sort_estimate_out_batch_bytes(st.col_kinds, emitted + 1, cand_var)!
			if max_out_bytes > 0 && cand_out > max_out_bytes {
				break
			}
			cand_tot := checked_add_u64(checked_add_u64(cur_worst_active, tree_bytes)!,
				cand_out)!
			if cand_tot > st.budget_bytes {
				break
			}
		}
		used_var_bytes = checked_add_u64(used_var_bytes, rvb)!
		obase := w * st.n_cols
		for ci := 0; ci < st.n_cols; ci++ {
			append_topn_out_cell(&st.out_views[obase + ci], row, ci, mut bb)!
		}
		emitted++
		st.active_row[w]++
		if st.active_row[w] >= st.active_rows[w] {
			ext_sort_load_next_chunk_for_run(mut st, spill_ptr, w)!
			cur_worst_active = ext_sort_worst_active_mem(st)!
		}
		// Replay path from leaf w up to root tree[1] in O(log2(K)) comparisons.
		mut p := (st.tree_leaves + w) >> 1
		for p >= 1 {
			l := st.tree[p * 2]
			r := st.tree[p * 2 + 1]
			st.tree[p] = if ext_sort_run_less(st, l, r) { l } else { r }
			p >>= 1
		}
	}
	if emitted == 0 {
		bb.destroy()
		free_slot(bb)
		st.done = true
		return columnar.Batch{}, false
	}
	mut res := bb.finish()!
	bb.destroy()
	free_slot(bb)
	ok = true
	tot_mem := checked_add_u64(checked_add_u64(st.active_mem, res.size_bytes())!, tree_bytes) or {
		res.destroy()
		return err
	}
	if tot_mem > st.budget_bytes {
		res.destroy()
		return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'external sort merge batch exceeds memory_budget_bytes')
	}
	if tot_mem > st.peak_mem {
		st.peak_mem = tot_mem
	}
	if st.tree[1] >= st.k || !st.active_has[st.tree[1]] {
		st.done = true
	}
	return res, true
}

fn compute_safe_fan_in(max_chunk_bytes u64, budget u64, batch_size int) !int {
	chunk_est := if max_chunk_bytes > 0 { max_chunk_bytes } else { u64(64) }
	// Account 2 active chunks minimum + 1 output chunk + winner-tree array overhead against budget.
	tree_overhead := u64(ext_sort_max_fan_in * 2) * u64(sizeof(int)) + u64(64)
	min_need := checked_add_u64(tree_overhead, checked_mul_u64(chunk_est, u64(3))!)!
	if budget < min_need {
		// Try tighter tree overhead for small fan-in (2..4).
		small_tree := u64(8) * u64(sizeof(int)) + u64(64)
		small_need := checked_add_u64(small_tree, checked_mul_u64(chunk_est, u64(3))!)!
		if budget < small_need {
			return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'external sort merge fan-in exceeds memory_budget_bytes')
		}
		return 2
	}
	avail := budget - tree_overhead - chunk_est
	mut f := int(avail / chunk_est)
	if f < 2 {
		return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'external sort merge fan-in exceeds memory_budget_bytes')
	}
	if f > ext_sort_max_fan_in {
		f = ext_sort_max_fan_in
	}
	_ = batch_size
	return f
}

fn reduce_runs_multipass(mut ctx bctx.Context, mut cur_spill SpillStore, mut cur_runs []ExtSortRun, s &schema.Schema, keys []SortKey, key_indices []int, key_kinds []schema.FieldKind, col_kinds []schema.FieldKind, nan_col columnar.NaNPolicy, chunk_rows int, init_fan_in int, exec_cfg ExecConfig, mut max_chunk_bytes &u64, mut total_spilled_batches &u64, mut total_spilled_bytes &u64, mut peak_mem &u64) ! {
	mut fan_in := init_fan_in
	for cur_runs.len > fan_in {
		check_ctx_ready(&ctx)!
		cur_live := cur_spill.spilled_bytes()
		if cur_live >= exec_cfg.max_spill_bytes {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'external sort multi-pass spill exceeds max_spill_bytes')
		}
		rem_spill_cap := exec_cfg.max_spill_bytes - cur_live
		mut next_spill := new_spill_store(exec_cfg.spill_policy, exec_cfg.spill_dir, rem_spill_cap)!
		mut next_runs := []ExtSortRun{cap: ceil_div_pos(cur_runs.len, fan_in)}
		mut pass_ok := false
		defer {
			if !pass_ok {
				for ni in 0 .. next_runs.len {
					destroy_ext_sort_run(mut next_runs[ni])
				}
				if next_runs.cap > 0 {
					unsafe { (&array(&next_runs)).free() }
				}
				next_spill.destroy()
			}
		}

		mut pass_max_chunk := u64(0)
		mut r_off := 0
		for r_off < cur_runs.len {
			check_ctx_ready(&ctx)!
			rem := cur_runs.len - r_off
			take := if rem < fan_in { rem } else { fan_in }
			mut group_runs := []ExtSortRun{cap: take}
			mut group_owned := true
			defer {
				if group_owned {
					for gi in 0 .. group_runs.len {
						destroy_ext_sort_run(mut group_runs[gi])
					}
					if group_runs.cap > 0 {
						unsafe { (&array(&group_runs)).free() }
					}
				}
			}
			for gi := 0; gi < take; gi++ {
				group_runs << cur_runs[r_off + gi]
				cur_runs[r_off + gi] = ExtSortRun{}
			}
			group_owned = false
			mut mstate := ext_sort_init_merge_state(SpillStore{}, false, &cur_spill,
				mut group_runs, s, keys, key_indices, key_kinds, col_kinds, nan_col, chunk_rows,
				exec_cfg.memory_budget_bytes, unsafe { *max_chunk_bytes })!
			mut out_fids := []int{cap: 8}
			mut m_ok := false
			defer {
				destroy_ext_sort_merge_state(mut mstate)
				free_slot(mstate)
				if !m_ok && out_fids.cap > 0 {
					unsafe { out_fids.free() }
				}
			}
			pass_chunk_cap := if exec_cfg.memory_budget_bytes / 6 > 64 {
				exec_cfg.memory_budget_bytes / 6
			} else {
				u64(64)
			}
			for {
				mut mb, has := ext_sort_merge_next_batch(mut ctx, mut mstate, &cur_spill,
					chunk_rows, pass_chunk_cap)!
				if !has {
					break
				}
				if mb.size_bytes() > pass_max_chunk {
					pass_max_chunk = mb.size_bytes()
				}
				fid := next_spill.spill_batch(&mb) or {
					mb.destroy()
					return err
				}
				mb.destroy()
				append_int_owned(mut out_fids, fid)
			}
			if mstate.peak_mem > unsafe { *peak_mem } {
				unsafe {
					*peak_mem = mstate.peak_mem
				}
			}
			m_ok = true
			append_ext_sort_run(mut next_runs, ExtSortRun{
				frame_ids: out_fids
			})
			r_off += take
		}

		unsafe {
			*total_spilled_batches += next_spill.spilled_batches()
			*total_spilled_bytes += next_spill.spilled_bytes()
			if pass_max_chunk > 0 {
				*max_chunk_bytes = pass_max_chunk
			}
		}
		destroy_ext_sort_runs(mut cur_runs)
		cur_spill.close()!
		cur_spill = next_spill
		unsafe {
			cur_runs = next_runs
		}
		pass_ok = true
		if cur_runs.len > 1 {
			fan_in = compute_safe_fan_in(unsafe { *max_chunk_bytes }, exec_cfg.memory_budget_bytes,
				exec_cfg.batch_size)!
		}
	}
}

struct SortFeedResult {
mut:
	spilled        bool
	in_mem_batches []columnar.Batch
	ext_state      &ExtSortMergeState = unsafe { nil }
	st             ExecStats
}

fn destroy_sort_feed_result(mut res SortFeedResult) {
	free_batch_slice(mut res.in_mem_batches)
	res.in_mem_batches = []columnar.Batch{}
	if res.ext_state != unsafe { nil } {
		destroy_ext_sort_merge_state(mut res.ext_state)
		free_slot(res.ext_state)
		res.ext_state = unsafe { nil }
	}
}

fn sort_in_memory_batches(mut ctx bctx.Context, mut acc_batches []columnar.Batch, total_batches_in u64, effective_schema &schema.Schema, keys []SortKey, key_indices []int, key_kinds []schema.FieldKind, nan_col columnar.NaNPolicy, exec_cfg ExecConfig) !([]columnar.Batch, ExecStats) {
	mut all_b := alloc_slot[columnar.Batch]()!
	unsafe {
		*all_b = concat_batches_with_schema(acc_batches, effective_schema, nan_col) or {
			free_slot(all_b)
			return err
		}
	}
	free_batch_slice(mut acc_batches)
	acc_batches = []columnar.Batch{}

	n := all_b.row_count()
	if n == 0 {
		all_b.destroy()
		free_slot(all_b)
		return []columnar.Batch{}, ExecStats{
			batches_in: total_batches_in
		}
	}
	sort_mem := compute_sort_mem(all_b.size_bytes(), n) or {
		all_b.destroy()
		free_slot(all_b)
		return err
	}
	if sort_mem > exec_cfg.memory_budget_bytes {
		all_b.destroy()
		free_slot(all_b)
		return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'sort memory exceeds memory_budget_bytes')
	}

	mut views := []SortKeyView{cap: keys.len}
	mut indices := []int{len: n, cap: n}
	mut scratch := []int{len: n, cap: n}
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
	for ki in 0 .. keys.len {
		views << resolve_sort_key_view(all_b, key_indices[ki], key_kinds[ki])!
	}
	sort_indices_stable(mut ctx, views, keys, n, mut indices, mut scratch)!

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
		batches_in:        total_batches_in
		batches_out:       u64(chunked.len)
		rows_in:           u64(n)
		rows_out:          u64(n)
		peak_memory_bytes: sort_mem
	}
}

struct SortInputFeed {
mut:
	use_pull    bool
	pull_cur    PullCursor
	in_batches  []columnar.Batch
	in_idx      int
	owns_inputs bool
}

fn (mut f SortInputFeed) next(mut ctx bctx.Context) !(columnar.Batch, bool) {
	if f.use_pull {
		pb := f.pull_cur.next(mut ctx)!
		if !pb.has_batch {
			return columnar.Batch{}, false
		}
		return pb.batch, true
	}
	for f.in_idx < f.in_batches.len {
		i := f.in_idx
		f.in_idx++
		if f.owns_inputs {
			b := f.in_batches[i]
			f.in_batches[i] = columnar.Batch{}
			return b, true
		}
		return f.in_batches[i].slice(0, f.in_batches[i].row_count())!, true
	}
	return columnar.Batch{}, false
}

fn (mut f SortInputFeed) destroy() {
	if f.use_pull {
		f.pull_cur.destroy()
	} else if f.owns_inputs {
		free_batch_slice(mut f.in_batches)
		f.in_batches = []columnar.Batch{}
	}
}

fn exec_sort_feed(mut ctx bctx.Context, mut feed SortInputFeed, in_schema &schema.Schema, keys []SortKey, sem PlanSemantics, exec_cfg ExecConfig) !SortFeedResult {
	check_ctx_ready(&ctx)!
	nan_col := make_col_nan_policy(sem.nan_policy)

	mut actual_s_slot := alloc_slot[schema.Schema]()!
	mut has_actual_s := false
	defer {
		if has_actual_s {
			actual_s_slot.destroy()
		}
		free_slot(actual_s_slot)
	}

	mut key_indices := []int{cap: keys.len}
	mut key_kinds := []schema.FieldKind{cap: keys.len}
	mut col_kinds := []schema.FieldKind{cap: in_schema.field_count()}
	defer {
		if key_indices.cap > 0 {
			unsafe { key_indices.free() }
		}
		if key_kinds.cap > 0 {
			unsafe { key_kinds.free() }
		}
		if col_kinds.cap > 0 {
			unsafe { col_kinds.free() }
		}
	}
	for k in keys {
		ci, ck := find_schema_col_index(in_schema, k.column)!
		key_indices << ci
		key_kinds << ck
	}
	for ci in 0 .. in_schema.field_count() {
		col_kinds << in_schema.field_at(ci)!.kind
	}

	mut acc_batches := []columnar.Batch{cap: 8}
	mut acc_rows := 0
	mut acc_bytes := u64(0)
	mut spill := SpillStore{}
	mut has_spill := false
	mut runs := []ExtSortRun{}
	mut ok := false
	defer {
		for ai in 0 .. acc_batches.len {
			acc_batches[ai].destroy()
		}
		if acc_batches.cap > 0 {
			unsafe { (&array(&acc_batches)).free() }
		}
		if !ok {
			for ri in 0 .. runs.len {
				destroy_ext_sort_run(mut runs[ri])
			}
			if runs.cap > 0 {
				unsafe { (&array(&runs)).free() }
			}
			if has_spill {
				spill.destroy()
			}
		}
	}

	mut total_batches_in := u64(0)
	mut total_rows_in := u64(0)
	mut max_chunk_bytes := u64(0)
	mut peak_mem := u64(0)
	mut merge_chunk_rows := exec_cfg.batch_size
	mut bpr_est := u64(0)

	for {
		check_ctx_ready(&ctx)!
		mut b, has := feed.next(mut ctx)!
		if !has {
			break
		}
		total_batches_in++
		rc := b.row_count()
		if rc == 0 {
			b.destroy()
			continue
		}
		if !has_actual_s {
			unsafe {
				*actual_s_slot = b.clone_schema() or {
					b.destroy()
					return err
				}
			}
			has_actual_s = true
		}
		effective_schema := if has_actual_s { actual_s_slot } else { in_schema }
		if sem.nan_policy == .reject_nan {
			validate_non_finite_batch_float_cols(&b, effective_schema) or {
				b.destroy()
				return err
			}
		}
		total_rows_in += u64(rc)
		b_logical := estimate_batch_logical_bytes(&b, col_kinds) or {
			b.destroy()
			return err
		}
		if bpr_est == 0 {
			bpr_est = (b_logical + u64(rc) - 1) / u64(rc)
			if bpr_est < 8 {
				bpr_est = 8
			}
			merge_chunk_rows = compute_merge_chunk_rows(bpr_est, exec_cfg.memory_budget_bytes,
				exec_cfg.batch_size)
		}

		// Slice large incoming batches into budget-fitting pieces when needed.
		mut sub_off := 0
		for sub_off < rc {
			rem := rc - sub_off
			mut take := rem
			mut sub := if sub_off == 0 && take == rc {
				b
			} else {
				b.slice(sub_off, take) or {
					b.destroy()
					return err
				}
			}
			sub_sz := if sub_off == 0 && take == rc {
				b_logical
			} else {
				estimate_batch_logical_bytes(&sub, col_kinds) or {
					sub.destroy()
					b.destroy()
					return err
				}
			}
			if acc_rows > max_int - take {
				if sub_off == 0 && take == rc {
					b = columnar.Batch{}
				}
				sub.destroy()
				b.destroy()
				return errors.new_literal(err_overflow, .invalid_input, 'sort run row count overflow')
			}
			cand_rows := acc_rows + take
			cand_bytes := checked_add_u64(acc_bytes, sub_sz) or {
				if sub_off == 0 && take == rc {
					b = columnar.Batch{}
				}
				sub.destroy()
				b.destroy()
				return err
			}
			cand_mem := compute_sort_mem(cand_bytes, cand_rows) or {
				if sub_off == 0 && take == rc {
					b = columnar.Batch{}
				}
				sub.destroy()
				b.destroy()
				return err
			}
			if cand_mem > exec_cfg.memory_budget_bytes {
				if exec_cfg.spill_policy == .forbid_spill {
					if sub_off == 0 && take == rc {
						b = columnar.Batch{}
					}
					sub.destroy()
					b.destroy()
					return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'sort memory exceeds memory_budget_bytes')
				}
				if exec_cfg.memory_budget_bytes <= 64 {
					if sub_off == 0 && take == rc {
						b = columnar.Batch{}
					}
					sub.destroy()
					b.destroy()
					return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'sort memory_budget_bytes too small')
				}
				if !has_spill {
					spill = new_spill_store(exec_cfg.spill_policy, exec_cfg.spill_dir,
						exec_cfg.max_spill_bytes) or {
						if sub_off == 0 && take == rc {
							b = columnar.Batch{}
						}
						sub.destroy()
						b.destroy()
						return err
					}
					has_spill = true
				}
				// Flush accumulated run first if non-empty.
				if acc_rows > 0 {
					if !(sub_off == 0 && take == rc) {
						sub.destroy()
					}
					r_out := spill_sorted_run_from_batches(mut ctx, mut acc_batches,
						effective_schema, keys, key_indices, key_kinds, col_kinds, nan_col,
						merge_chunk_rows, exec_cfg.memory_budget_bytes, mut spill, mut &max_chunk_bytes,
						mut &peak_mem) or {
						b.destroy()
						return err
					}
					append_ext_sort_run(mut runs, r_out)
					acc_rows = 0
					acc_bytes = 0
					continue
				}
				// Single slice alone still exceeds budget: halve take if possible.
				if take > 1 {
					if !(sub_off == 0 && take == rc) {
						sub.destroy()
					}
					row_denom := checked_add_u64(bpr_est, u64(sizeof(int)) * 2) or {
						b.destroy()
						return err
					}
					max_r_u64 := (exec_cfg.memory_budget_bytes - 64) / row_denom
					max_r := if max_r_u64 > u64(max_int) { max_int } else { int(max_r_u64) }
					next_take := if max_r >= 1 && max_r < take { max_r } else { take / 2 }
					mut piece := b.slice(sub_off, next_take) or {
						b.destroy()
						return err
					}
					piece_sz := estimate_batch_logical_bytes(&piece, col_kinds) or {
						piece.destroy()
						b.destroy()
						return err
					}
					piece_mem := compute_sort_mem(piece_sz, next_take) or {
						piece.destroy()
						b.destroy()
						return err
					}
					if piece_mem > exec_cfg.memory_budget_bytes {
						// Shrink iteratively until it fits or fails at 1 row.
						piece.destroy()
						mut shrunk := next_take / 2
						mut found := false
						for shrunk >= 1 {
							mut p2 := b.slice(sub_off, shrunk) or {
								b.destroy()
								return err
							}
							p2_sz := estimate_batch_logical_bytes(&p2, col_kinds) or {
								p2.destroy()
								b.destroy()
								return err
							}
							pm2 := compute_sort_mem(p2_sz, shrunk) or {
								p2.destroy()
								b.destroy()
								return err
							}
							if pm2 <= exec_cfg.memory_budget_bytes {
								append_batch_owned(mut acc_batches, p2)
								acc_rows += shrunk
								acc_bytes += p2_sz
								sub_off += shrunk
								found = true
								break
							}
							p2.destroy()
							shrunk /= 2
						}
						if !found {
							b.destroy()
							return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'single sort row exceeds memory_budget_bytes')
						}
						continue
					}
					append_batch_owned(mut acc_batches, piece)
					acc_rows += next_take
					acc_bytes += piece_sz
					sub_off += next_take
					continue
				}
				// Even a single row exceeds budget: fail closed.
				if sub_off == 0 && take == rc {
					b = columnar.Batch{}
				}
				sub.destroy()
				b.destroy()
				return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'single sort row exceeds memory_budget_bytes')
			}
			// Fits within budget.
			if sub_off == 0 && take == rc {
				b = columnar.Batch{}
			}
			append_batch_owned(mut acc_batches, sub)
			acc_rows += take
			acc_bytes += sub_sz
			sub_off += take
		}
		b.destroy()
	}

	effective_schema := if has_actual_s { actual_s_slot } else { in_schema }
	if !has_spill {
		// Zero-spill fast path: everything fit inside memory_budget_bytes.
		if acc_rows == 0 {
			ok = true
			return SortFeedResult{
				spilled:        false
				in_mem_batches: []columnar.Batch{}
				st:             ExecStats{
					batches_in: total_batches_in
				}
			}
		}
		out_b, st := sort_in_memory_batches(mut ctx, mut acc_batches, total_batches_in,
			effective_schema, keys, key_indices, key_kinds, nan_col, exec_cfg)!
		ok = true
		return SortFeedResult{
			spilled:        false
			in_mem_batches: out_b
			st:             st
		}
	}

	// Flush final accumulated run into SpillStore.
	if acc_rows > 0 {
		r_last := spill_sorted_run_from_batches(mut ctx, mut acc_batches, effective_schema,
			keys, key_indices, key_kinds, col_kinds, nan_col, merge_chunk_rows, exec_cfg.memory_budget_bytes,
			mut spill, mut &max_chunk_bytes, mut &peak_mem)!
		append_ext_sort_run(mut runs, r_last)
		acc_rows = 0
		acc_bytes = 0
	}

	mut total_spilled_batches := spill.spilled_batches()
	mut total_spilled_bytes := spill.spilled_bytes()
	fan_in := compute_safe_fan_in(max_chunk_bytes, exec_cfg.memory_budget_bytes, exec_cfg.batch_size)!
	if runs.len > fan_in {
		reduce_runs_multipass(mut ctx, mut spill, mut runs, effective_schema, keys, key_indices,
			key_kinds, col_kinds, nan_col, merge_chunk_rows, fan_in, exec_cfg, mut &max_chunk_bytes,
			mut &total_spilled_batches, mut &total_spilled_bytes, mut &peak_mem)!
	}

	// Transfer ownership of spill and runs into ExtSortMergeState for lazy k-way merge streaming.
	out_chunk_rows := if merge_chunk_rows < exec_cfg.batch_size {
		merge_chunk_rows
	} else {
		exec_cfg.batch_size
	}
	final_spill := spill
	mut final_runs := runs
	has_spill = false
	runs = []ExtSortRun{}
	mut mstate := ext_sort_init_merge_state(final_spill, true, unsafe { nil }, mut final_runs,
		effective_schema, keys, key_indices, key_kinds, col_kinds, nan_col, out_chunk_rows,
		exec_cfg.memory_budget_bytes, max_chunk_bytes)!
	if mstate.peak_mem > peak_mem {
		peak_mem = mstate.peak_mem
	}
	ok = true
	return SortFeedResult{
		spilled:   true
		ext_state: mstate
		st:        ExecStats{
			batches_in:        total_batches_in
			rows_in:           total_rows_in
			peak_memory_bytes: peak_mem
			spilled_batches:   total_spilled_batches
			spilled_bytes:     total_spilled_bytes
		}
	}
}

fn exec_sort_batches(mut ctx bctx.Context, inputs []columnar.Batch, in_schema &schema.Schema, keys []SortKey, sem PlanSemantics, exec_cfg ExecConfig) !([]columnar.Batch, ExecStats) {
	mut feed := SortInputFeed{
		use_pull:    false
		in_batches:  inputs
		owns_inputs: false
	}
	defer {
		feed.destroy()
	}
	mut res := exec_sort_feed(mut ctx, mut feed, in_schema, keys, sem, exec_cfg)!
	if !res.spilled {
		return res.in_mem_batches, res.st
	}
	mut out := []columnar.Batch{cap: 8}
	mut out_ok := false
	defer {
		destroy_sort_feed_result(mut res)
		if !out_ok {
			for oi in 0 .. out.len {
				out[oi].destroy()
			}
			if out.cap > 0 {
				unsafe { (&array(&out)).free() }
			}
		}
	}
	mut rows_out := u64(0)
	for {
		mb, has := ext_sort_merge_next_batch(mut ctx, mut res.ext_state, unsafe { nil },
			res.ext_state.batch_size, 0)!
		if !has {
			break
		}
		rows_out += u64(mb.row_count())
		append_batch_owned(mut out, mb)
	}
	peak := if res.ext_state.peak_mem > res.st.peak_memory_bytes {
		res.ext_state.peak_mem
	} else {
		res.st.peak_memory_bytes
	}
	res.ext_state.spill.close()!
	out_st := ExecStats{
		batches_in:        res.st.batches_in
		batches_out:       u64(out.len)
		rows_in:           res.st.rows_in
		rows_out:          rows_out
		peak_memory_bytes: peak
		spilled_batches:   res.st.spilled_batches
		spilled_bytes:     res.st.spilled_bytes
	}
	out_ok = true
	return out, out_st
}

fn exec_node_sort_cursor(mut ctx bctx.Context, p &Plan, node &PlanNode, exec_cfg ExecConfig) !BatchCursor {
	in_schema := &p.nodes[node.left].out_schema
	mut child_st := ExecStats{}
	mut feed := SortInputFeed{}
	if pull_cur := open_internal_pull_from_node_no_limit(p, node.left, exec_cfg) {
		feed = SortInputFeed{
			use_pull: true
			pull_cur: pull_cur
		}
	} else {
		code := errors.code_of(err)
		if code != err_blocking_plan {
			return err
		}
		errors.destroy_error(err)
		child_batches, cst := exec_plan_node(mut ctx, p, node.left, exec_cfg)!
		child_st = cst
		feed = SortInputFeed{
			use_pull:    false
			in_batches:  child_batches
			owns_inputs: true
		}
	}
	defer {
		feed.destroy()
	}

	mut res := exec_sort_feed(mut ctx, mut feed, in_schema, node.sort_keys, p.cfg.semantics,
		exec_cfg)!
	if feed.use_pull {
		pst := feed.pull_cur.stats()
		child_st = ExecStats{
			batches_in: pst.batches_in
			rows_in:    pst.rows_in
		}
	}
	mut merged_st := merge_stats(ExecStats{
		batches_in:        child_st.batches_in
		rows_in:           child_st.rows_in
		peak_memory_bytes: child_st.peak_memory_bytes
		spilled_batches:   child_st.spilled_batches
		spilled_bytes:     child_st.spilled_bytes
	}, res.st)
	if !res.spilled {
		return BatchCursor{
			batches:     res.in_mem_batches
			cursor_idx:  0
			closed:      false
			eos:         res.in_mem_batches.len == 0
			initialized: true
			st:          merged_st
		}
	}
	return BatchCursor{
		ext_sort:    res.ext_state
		cursor_idx:  0
		closed:      false
		eos:         res.ext_state.done
		initialized: true
		st:          merged_st
	}
}
