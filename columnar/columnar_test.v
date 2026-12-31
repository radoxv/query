module columnar

import base.errors
import base.resources
import codec.schema
import collections.bitset
import collections.hash
import math
import memory

fn own_slot[T]() &T {
	return unsafe { &T(vcalloc(int(sizeof(T)))) }
}

fn drop_slot[T](p &T) {
	if p != unsafe { nil } {
		unsafe { free(voidptr(p)) }
	}
}

fn make_test_schema() !schema.Schema {
	fields := [
		schema.FieldSpec{
			id:          1
			name:        'id'
			kind:        .i64_t
			requirement: .required
		},
		schema.FieldSpec{
			id:          2
			name:        'temp'
			kind:        .f32_t
			requirement: .optional
		},
	]
	defer {
		unsafe { fields.free() }
	}
	return schema.new_schema('sensors', schema.SchemaVersion{ major: 1 }, fields, schema.SchemaLimits{
		max_fields:     8
		max_name_bytes: 32
	})
}

fn test_zero_value_and_idempotent_destroy() {
	mut c := Column[f64]{}
	assert !c.is_valid()
	assert c.len() == 0
	if _, _ := c.at(0) {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}
	c.destroy()
	c.destroy()

	mut bc := BoolColumn{}
	assert !bc.is_valid()
	bc.destroy()
	bc.destroy()

	mut sc := StringColumn{}
	assert !sc.is_valid()
	sc.destroy()
	sc.destroy()

	mut byc := BytesColumn{}
	assert !byc.is_valid()
	byc.destroy()
	byc.destroy()

	mut bb := BatchBuilder{}
	if _ := bb.finish() {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}
	bb.destroy()
	bb.destroy()

	mut b := Batch{}
	assert !b.is_valid()
	if _ := b.column[i64]('x') {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}
	b.destroy()
	b.destroy()

	mut sel := Selection{}
	assert !sel.is_valid()
	sel.destroy()
	sel.destroy()

	mut sd := StringDictionary{}
	assert !sd.is_valid()
	sd.destroy()
	sd.destroy()

	mut id := IntDictionary{}
	assert !id.is_valid()
	id.destroy()
	id.destroy()

	mut exp := ArrowBatchExport{}
	assert !exp.is_valid()
	assert exp.is_released()
	exp.release()
	exp.destroy()
}

fn test_unset_configs_fail_closed() {
	if _ := new_column[i64](ColumnConfig{ max_rows: 4, nan_policy: .unset }) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}
	if _ := new_string_column(ColumnConfig{ max_rows: 4, max_data_bytes: 0, nan_policy: .allow_nan }) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}
	mut s := make_test_schema() or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		s.destroy()
	}
	if _ := new_batch_builder(&s, BatchConfig{ max_rows: 4, nan_policy: .unset }) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}
	empty_sel := []int{}
	defer {
		unsafe { empty_sel.free() }
	}
	if _ := new_selection(empty_sel, 4, .unset) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}
}

fn test_numeric_columns_all_types_and_nan_null_zero() {
	mut c_i8 := own_slot[Column[i8]]()
	unsafe {
		*c_i8 = new_column[i8](ColumnConfig{ max_rows: 2, nan_policy: .allow_nan }) or {
			errors.destroy_error(err)
			drop_slot(c_i8)
			assert false
			return
		}
	}
	c_i8.append(i8(-12)) or {
		errors.destroy_error(err)
		assert false
	}
	assert c_i8.field_kind() == .i8_t
	v_i8, ok_i8 := c_i8.at(0) or {
		errors.destroy_error(err)
		assert false
		i8(0), false
	}
	assert ok_i8 && v_i8 == i8(-12)
	c_i8.destroy()
	drop_slot(c_i8)

	mut c_u64 := own_slot[Column[u64]]()
	unsafe {
		*c_u64 = new_column[u64](ColumnConfig{ max_rows: 2, nan_policy: .allow_nan }) or {
			errors.destroy_error(err)
			drop_slot(c_u64)
			assert false
			return
		}
	}
	c_u64.append(u64(42)) or {
		errors.destroy_error(err)
		assert false
	}
	assert c_u64.field_kind() == .u64_t
	c_u64.destroy()
	drop_slot(c_u64)

	// f64: NULL != 0.0 != NaN under .allow_nan
	mut cf := own_slot[Column[f64]]()
	unsafe {
		*cf = new_column[f64](ColumnConfig{
			max_rows:   4
			nan_policy: .allow_nan
			nullable:   true
		}) or {
			errors.destroy_error(err)
			drop_slot(cf)
			assert false
			return
		}
	}
	cf.append(0.0) or {
		errors.destroy_error(err)
		assert false
	}
	cf.append(math.nan()) or {
		errors.destroy_error(err)
		assert false
	}
	cf.append_null() or {
		errors.destroy_error(err)
		assert false
	}
	assert cf.len() == 3
	assert cf.null_count() == 1
	assert !(cf.is_null(0) or {
		errors.destroy_error(err)
		true
	})
	assert !(cf.is_null(1) or {
		errors.destroy_error(err)
		true
	})
	assert cf.is_null(2) or {
		errors.destroy_error(err)
		false
	}
	assert math.is_nan(cf.value(1) or { 0.0 })
	assert cf.value(2) == none

	vw := cf.as_view() or {
		errors.destroy_error(err)
		assert false
		ColumnView[f64]{}
	}
	assert vw.alignment() == arrow_alignment
	vv := vw.values_view() or {
		errors.destroy_error(err)
		assert false
		memory.View[f64]{}
	}
	assert vv.alignment() == arrow_alignment

	mut cf_clone := own_slot[Column[f64]]()
	unsafe {
		*cf_clone = cf.clone() or {
			errors.destroy_error(err)
			drop_slot(cf_clone)
			assert false
			return
		}
	}
	assert cf_clone.len() == 3 && cf_clone.null_count() == 1
	cf_clone.destroy()
	drop_slot(cf_clone)

	mut bs := own_slot[bitset.BitSet]()
	unsafe {
		*bs = cf.validity_bitset() or {
			errors.destroy_error(err)
			drop_slot(bs)
			cf.destroy()
			drop_slot(cf)
			assert false
			return
		}
	}
	assert bs.count() == 2
	bs.destroy()
	drop_slot(bs)
	cf.destroy()
	drop_slot(cf)

	// .reject_nan atomicity
	mut cr := own_slot[Column[f64]]()
	unsafe {
		*cr = new_column[f64](ColumnConfig{
			max_rows:   3
			nan_policy: .reject_nan
			nullable:   false
		}) or {
			errors.destroy_error(err)
			drop_slot(cr)
			assert false
			return
		}
	}
	cr.append(1.5) or {
		errors.destroy_error(err)
		assert false
	}
	if _ := cr.append(math.nan()) {
		assert false
	} else {
		assert errors.code_of(err) == err_non_finite
		errors.destroy_error(err)
	}
	if _ := cr.append(math.inf(1)) {
		assert false
	} else {
		assert errors.code_of(err) == err_non_finite
		errors.destroy_error(err)
	}
	if _ := cr.append_null() {
		assert false
	} else {
		assert errors.code_of(err) == err_null_disallowed
		errors.destroy_error(err)
	}
	assert cr.len() == 1 && cr.null_count() == 0
	cr.destroy()
	drop_slot(cr)
}

fn test_bool_string_and_bytes_columns() {
	mut bc := own_slot[BoolColumn]()
	unsafe {
		*bc = new_bool_column(ColumnConfig{
			max_rows:   4
			nan_policy: .allow_nan
			nullable:   true
		}) or {
			errors.destroy_error(err)
			drop_slot(bc)
			assert false
			return
		}
	}
	bc.append(false) or {
		errors.destroy_error(err)
		assert false
	}
	bc.append(true) or {
		errors.destroy_error(err)
		assert false
	}
	bc.append_null() or {
		errors.destroy_error(err)
		assert false
	}
	assert bc.len() == 3 && bc.null_count() == 1
	b0, ok0 := bc.at(0) or {
		errors.destroy_error(err)
		assert false
		false, false
	}
	assert ok0 && !b0
	b1, ok1 := bc.at(1) or {
		errors.destroy_error(err)
		assert false
		false, false
	}
	assert ok1 && b1
	_, ok2 := bc.at(2) or {
		errors.destroy_error(err)
		assert false
		false, false
	}
	assert !ok2
	bc.destroy()
	drop_slot(bc)

	mut sc := own_slot[StringColumn]()
	unsafe {
		*sc = new_string_column(ColumnConfig{
			max_rows:       4
			max_data_bytes: 64
			nan_policy:     .allow_nan
			nullable:       true
		}) or {
			errors.destroy_error(err)
			drop_slot(sc)
			assert false
			return
		}
	}
	sc.append('') or {
		errors.destroy_error(err)
		assert false
	}
	sc.append_null() or {
		errors.destroy_error(err)
		assert false
	}
	sc.append('ok') or {
		errors.destroy_error(err)
		assert false
	}
	assert sc.len() == 3 && sc.null_count() == 1
	mut ts0 := own_slot[TextSlice]()
	mut tok0 := false
	unsafe {
		*ts0, tok0 = sc.at(0) or {
			errors.destroy_error(err)
			assert false
			TextSlice{}, false
		}
	}
	assert tok0 && ts0.len() == 0
	drop_slot(ts0)
	assert sc.is_null(1) or {
		errors.destroy_error(err)
		false
	}
	mut cloned_s := own_slot[string]()
	mut ok_cs := false
	unsafe {
		*cloned_s, ok_cs = sc.clone_at(2) or {
			errors.destroy_error(err)
			assert false
			'', false
		}
	}
	assert ok_cs && *cloned_s == 'ok'
	unsafe {
		cloned_s.free()
	}
	drop_slot(cloned_s)

	// Invalid UTF-8 rejected atomically
	bad_ptr := unsafe { &u8(C.query_arrow_alloc_block(2)) }
	unsafe {
		bad_ptr[0] = 0xff
		bad_ptr[1] = 0xfe
	}
	bad_str := unsafe { tos(bad_ptr, 2) }
	if _ := sc.append(bad_str) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_utf8
		errors.destroy_error(err)
	}
	unsafe { C.query_arrow_free(bad_ptr) }
	assert sc.len() == 3
	sc.destroy()
	drop_slot(sc)

	mut byc := own_slot[BytesColumn]()
	unsafe {
		*byc = new_bytes_column(ColumnConfig{
			max_rows:       3
			max_data_bytes: 32
			nan_policy:     .allow_nan
			nullable:       true
		}) or {
			errors.destroy_error(err)
			drop_slot(byc)
			assert false
			return
		}
	}
	mut payload := own_slot[[]u8]()
	unsafe {
		*payload = []u8{len: 3, cap: 3}
		(*payload)[0] = 1
		(*payload)[1] = 2
		(*payload)[2] = 3
	}
	byc.append(*payload) or {
		errors.destroy_error(err)
		assert false
	}
	unsafe { payload.free() }
	drop_slot(payload)
	byc.append_null() or {
		errors.destroy_error(err)
		assert false
	}
	mut bv0 := own_slot[memory.View[u8]]()
	mut bok0 := false
	unsafe {
		*bv0, bok0 = byc.at(0) or {
			errors.destroy_error(err)
			assert false
			memory.View[u8]{}, false
		}
	}
	assert bok0 && bv0.len() == 3
	if b_elem := bv0.at(2) {
		assert b_elem == u8(3)
	} else {
		errors.destroy_error(err)
		assert false
	}
	drop_slot(bv0)
	byc.destroy()
	drop_slot(byc)
}

fn test_batch_equal_length_slice_project_and_survival() {
	mut s := make_test_schema() or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		s.destroy()
	}
	mut bb := new_batch_builder(&s, BatchConfig{
		max_rows:         4
		max_string_bytes: 64
		nan_policy:       .allow_nan
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		bb.destroy()
	}
	bb.append_i64(0, 10) or {
		errors.destroy_error(err)
		assert false
	}
	bb.append_i64(0, 20) or {
		errors.destroy_error(err)
		assert false
	}
	bb.append_i64(0, 30) or {
		errors.destroy_error(err)
		assert false
	}
	bb.append_f32(1, f32(1.5)) or {
		errors.destroy_error(err)
		assert false
	}
	bb.append_f32(1, f32(2.5)) or {
		errors.destroy_error(err)
		assert false
	}
	// Ragged finish() must fail without mutating bb
	if _ := bb.finish() {
		assert false
	} else {
		assert errors.code_of(err) == err_length_mismatch
		errors.destroy_error(err)
	}
	bb.append_null(1) or {
		errors.destroy_error(err)
		assert false
	}
	mut batch := bb.finish() or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert batch.row_count() == 3 && batch.column_count() == 2

	if _ := batch.column[i32]('temp') {
		assert false
	} else {
		assert errors.code_of(err) == err_type_mismatch
		errors.destroy_error(err)
	}

	mut sl := batch.slice(1, 2) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		sl.destroy()
	}
	proj_names := ['temp', 'id']
	defer {
		unsafe { (&array(&proj_names)).free() }
	}
	mut proj := sl.project(proj_names) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		proj.destroy()
	}

	// Destroy parent batch before reading slice and project!
	batch.destroy()

	f0 := proj.field_at(0) or {
		errors.destroy_error(err)
		assert false
		return
	}
	f1 := proj.field_at(1) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert f0.name == 'temp' && f0.id == 1
	assert f1.name == 'id' && f1.id == 2

	id_col := proj.column[i64]('id') or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert id_col.len() == 2
	v0, ok0 := id_col.at(0) or {
		errors.destroy_error(err)
		assert false
		return
	}
	v1, ok1 := id_col.at(1) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert ok0 && v0 == 20 && ok1 && v1 == 30
}

fn test_selection_compact_and_bitset_roundtrip() {
	mut s := own_slot[schema.Schema]()
	unsafe {
		*s = make_test_schema() or {
			errors.destroy_error(err)
			drop_slot(s)
			assert false
			return
		}
	}
	mut bb := own_slot[BatchBuilder]()
	unsafe {
		*bb = new_batch_builder(s, BatchConfig{
			max_rows:   8
			nan_policy: .allow_nan
		}) or {
			errors.destroy_error(err)
			drop_slot(bb)
			s.destroy()
			drop_slot(s)
			assert false
			return
		}
	}
	s.destroy()
	drop_slot(s)
	samples := [i64(10), 20, 30, 40, 50]
	for i, v in samples {
		bb.append_i64(0, v) or {
			errors.destroy_error(err)
			assert false
		}
		if i == 3 {
			bb.append_null(1) or {
				errors.destroy_error(err)
				assert false
			}
		} else {
			bb.append_f32(1, f32(i)) or {
				errors.destroy_error(err)
				assert false
			}
		}
	}
	unsafe { samples.free() }
	mut batch := own_slot[Batch]()
	unsafe {
		*batch = bb.finish() or {
			errors.destroy_error(err)
			drop_slot(batch)
			bb.destroy()
			drop_slot(bb)
			assert false
			return
		}
	}
	bb.destroy()
	drop_slot(bb)

	unsorted := [3, 1]
	if _ := new_selection(unsorted, 5, .preserve_order) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_selection
		errors.destroy_error(err)
	}
	unsafe { unsorted.free() }

	sel_idx := [1, 3, 4]
	mut sel := own_slot[Selection]()
	unsafe {
		*sel = new_selection(sel_idx, 5, .preserve_order) or {
			errors.destroy_error(err)
			drop_slot(sel)
			assert false
			return
		}
	}
	unsafe { sel_idx.free() }
	mut compacted := own_slot[Batch]()
	unsafe {
		*compacted = sel.compact(batch, .preserve_order) or {
			errors.destroy_error(err)
			drop_slot(compacted)
			assert false
			return
		}
	}
	sel.destroy()
	drop_slot(sel)
	batch.destroy()
	drop_slot(batch)
	assert compacted.row_count() == 3
	tc := compacted.column[f32]('temp') or {
		errors.destroy_error(err)
		assert false
		ColumnView[f32]{}
	}
	assert tc.is_null(1) or {
		errors.destroy_error(err)
		false
	}
	compacted.destroy()
	drop_slot(compacted)

	idx_a := [0, 2, 4]
	idx_b := [2, 3, 4]
	mut sa := own_slot[Selection]()
	unsafe {
		*sa = new_selection(idx_a, 5, .preserve_order) or {
			errors.destroy_error(err)
			drop_slot(sa)
			assert false
			return
		}
	}
	mut bs := own_slot[bitset.BitSet]()
	unsafe {
		*bs = sa.to_bitset() or {
			errors.destroy_error(err)
			drop_slot(bs)
			sa.destroy()
			drop_slot(sa)
			assert false
			return
		}
	}
	sa.destroy()
	drop_slot(sa)
	mut sa2 := own_slot[Selection]()
	unsafe {
		*sa2 = selection_from_bitset(bs) or {
			errors.destroy_error(err)
			drop_slot(sa2)
			assert false
			return
		}
	}
	bs.destroy()
	drop_slot(bs)
	mut sb := own_slot[Selection]()
	unsafe {
		*sb = new_selection(idx_b, 5, .preserve_order) or {
			errors.destroy_error(err)
			drop_slot(sb)
			assert false
			return
		}
	}
	unsafe {
		idx_a.free()
		idx_b.free()
	}
	mut inter := own_slot[Selection]()
	unsafe {
		*inter = sa2.intersect(sb) or {
			errors.destroy_error(err)
			drop_slot(inter)
			assert false
			return
		}
	}
	sa2.destroy()
	drop_slot(sa2)
	sb.destroy()
	drop_slot(sb)
	assert inter.len() == 2 && inter.is_ordered()
	assert (inter.at(0) or { -1 }) == 2 && (inter.at(1) or { -1 }) == 4
	inter.destroy()
	drop_slot(inter)
}

fn test_dictionaries_string_and_i64() {
	mut sc := own_slot[StringColumn]()
	unsafe {
		*sc = new_string_column(ColumnConfig{
			max_rows:       8
			max_data_bytes: 64
			nan_policy:     .allow_nan
			nullable:       true
		}) or {
			errors.destroy_error(err)
			drop_slot(sc)
			assert false
			return
		}
	}
	sc.append('b') or {
		errors.destroy_error(err)
		assert false
	}
	sc.append_null() or {
		errors.destroy_error(err)
		assert false
	}
	sc.append('a') or {
		errors.destroy_error(err)
		assert false
	}
	sc.append('b') or {
		errors.destroy_error(err)
		assert false
	}
	sc.append('') or {
		errors.destroy_error(err)
		assert false
	}
	sv := sc.as_view() or {
		errors.destroy_error(err)
		sc.destroy()
		drop_slot(sc)
		assert false
		return
	}
	cfg := DictConfig{
		max_entries:    8
		max_rows:       8
		max_dict_bytes: 64
		seed:           hash.HashSeed{
			k0: 1
			k1: 2
		}
	}
	mut sd := own_slot[StringDictionary]()
	unsafe {
		*sd = encode_string_column(sv, cfg) or {
			errors.destroy_error(err)
			drop_slot(sd)
			sc.destroy()
			drop_slot(sc)
			assert false
			return
		}
	}
	sc.destroy()
	drop_slot(sc)
	assert sd.dict_len() == 3 && sd.null_count() == 1 && sd.len() == 5
	mut decoded := own_slot[StringColumn]()
	unsafe {
		*decoded = sd.decode() or {
			errors.destroy_error(err)
			drop_slot(decoded)
			sd.destroy()
			drop_slot(sd)
			assert false
			return
		}
	}
	sd.destroy()
	drop_slot(sd)
	assert decoded.len() == 5 && decoded.null_count() == 1
	assert decoded.equals_at(0, 'b') or { false }
	assert decoded.is_null(1) or { false }
	assert decoded.equals_at(4, '') or { false }
	decoded.destroy()
	drop_slot(decoded)

	dv := ['x', 'y']
	bad_codes := [i32(0), 9]
	defer {
		unsafe {
			(&array(&dv)).free()
			bad_codes.free()
		}
	}
	if _ := string_dict_from_parts(dv, bad_codes, unsafe { nil }, cfg) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_dictionary
		errors.destroy_error(err)
	}

	// IntDictionary
	mut ic := own_slot[Column[i64]]()
	unsafe {
		*ic = new_column[i64](ColumnConfig{
			max_rows:   4
			nan_policy: .allow_nan
			nullable:   true
		}) or {
			errors.destroy_error(err)
			drop_slot(ic)
			assert false
			return
		}
	}
	ic.append(100) or {
		errors.destroy_error(err)
		assert false
	}
	ic.append_null() or {
		errors.destroy_error(err)
		assert false
	}
	ic.append(100) or {
		errors.destroy_error(err)
		assert false
	}
	iv := ic.as_view() or {
		errors.destroy_error(err)
		ic.destroy()
		drop_slot(ic)
		assert false
		return
	}
	mut id := own_slot[IntDictionary]()
	unsafe {
		*id = encode_i64_column(iv, cfg) or {
			errors.destroy_error(err)
			drop_slot(id)
			ic.destroy()
			drop_slot(ic)
			assert false
			return
		}
	}
	ic.destroy()
	drop_slot(ic)
	assert id.dict_len() == 1 && id.null_count() == 1
	mut idec := own_slot[Column[i64]]()
	unsafe {
		*idec = id.decode() or {
			errors.destroy_error(err)
			drop_slot(idec)
			id.destroy()
			drop_slot(id)
			assert false
			return
		}
	}
	id.destroy()
	drop_slot(id)
	assert idec.len() == 3 && idec.null_count() == 1
	idec.destroy()
	drop_slot(idec)
}

fn test_arrow_export_adopt_copy_and_failures() {
	fields := [
		schema.FieldSpec{
			id:          1
			name:        'id'
			kind:        .i64_t
			requirement: .required
		},
		schema.FieldSpec{
			id:          2
			name:        'tag'
			kind:        .string_t
			requirement: .optional
		},
	]
	defer {
		unsafe { fields.free() }
	}
	mut s := schema.new_schema('arrow_t', schema.SchemaVersion{ major: 1 }, fields, schema.SchemaLimits{
		max_fields:     8
		max_name_bytes: 32
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		s.destroy()
	}
	mut bb := new_batch_builder(&s, BatchConfig{
		max_rows:         4
		max_string_bytes: 64
		nan_policy:       .allow_nan
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		bb.destroy()
	}
	bb.append_i64(0, 10) or {
		errors.destroy_error(err)
		assert false
	}
	bb.append_i64(0, 20) or {
		errors.destroy_error(err)
		assert false
	}
	bb.append_i64(0, 30) or {
		errors.destroy_error(err)
		assert false
	}
	bb.append_string(1, 'a') or {
		errors.destroy_error(err)
		assert false
	}
	bb.append_null(1) or {
		errors.destroy_error(err)
		assert false
	}
	bb.append_string(1, 'b') or {
		errors.destroy_error(err)
		assert false
	}
	mut batch := bb.finish() or {
		errors.destroy_error(err)
		assert false
		return
	}

	col0_addr := (batch.column_at[i64](0) or {
		errors.destroy_error(err)
		assert false
		return
	}).values_view() or {
		errors.destroy_error(err)
		assert false
		return
	}.address() or {
		errors.destroy_error(err)
		assert false
		return
	}

	mut exp := export_arrow_batch(&batch) or {
		errors.destroy_error(err)
		assert false
		return
	}
	exp_addr := exp.exported_data_address(0) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert exp_addr == col0_addr

	// Destroy original batch BEFORE zero-copy adopt!
	batch.destroy()

	icfg_adopt := ArrowImportConfig{
		policy:        .zero_copy_adopt
		nan_policy:    .allow_nan
		max_rows:      16
		max_bytes:     4096
		schema_limits: schema.SchemaLimits{
			max_fields:     8
			max_name_bytes: 32
		}
	}
	mut adopted := import_arrow_export(mut exp, icfg_adopt) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		adopted.destroy()
	}
	assert exp.is_released()
	assert adopted.row_count() == 3

	// Re-export and fail on unsupported format without releasing caller export
	mut exp2 := export_arrow_batch(&adopted) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		exp2.release()
		exp2.release()
	}
	mut rs := exp2.raw_schema() or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut ra := exp2.raw_array() or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut child0 := C.query_arrow_schema_child_at(rs, 0)
	orig_fmt := child0.format
	bad_fmt := 'tdD'
	child0.format = &char(bad_fmt.str)
	if _ := import_arrow_batch(mut rs, mut ra, icfg_adopt) {
		assert false
	} else {
		assert errors.code_of(err) == err_arrow_unsupported
		errors.destroy_error(err)
	}
	// Restore format and verify exp2 was NOT released on failure
	child0.format = orig_fmt
	assert exp2.is_valid()

	// Import via .copy
	icfg_copy := ArrowImportConfig{
		policy:        .copy
		nan_policy:    .allow_nan
		max_rows:      16
		max_bytes:     4096
		schema_limits: schema.SchemaLimits{
			max_fields:     8
			max_name_bytes: 32
		}
	}
	mut copied := import_arrow_export(mut exp2, icfg_copy) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		copied.destroy()
	}
	assert copied.row_count() == 3
}

fn test_budget_rollback_and_single_lease_lifecycle() {
	mut s := make_test_schema() or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		s.destroy()
	}
	mut tight := resources.new_budget(resources.BudgetOptions{
		limits:            resources.Limits{
			soft: resources.finite_limit(32)
			hard: resources.finite_limit(32)
		}
		max_active_leases: 8
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		tight.destroy()
	}
	if _ := new_batch_builder_with_budget(&s, BatchConfig{
		max_rows:   8
		nan_policy: .allow_nan
	}, mut tight)
	{
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}
	assert tight.used() == 0

	mut large := resources.new_budget(resources.BudgetOptions{
		limits:            resources.Limits{
			soft: resources.finite_limit(1 << 20)
			hard: resources.finite_limit(1 << 20)
		}
		max_active_leases: 16
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		large.destroy()
	}
	mut bb := new_batch_builder_with_budget(&s, BatchConfig{
		max_rows:   4
		nan_policy: .allow_nan
	}, mut large) or {
		errors.destroy_error(err)
		assert false
		return
	}
	used_after_build := large.used()
	assert used_after_build > 0
	bb.append_i64(0, 1) or {
		errors.destroy_error(err)
		assert false
	}
	bb.append_f32(1, f32(2.0)) or {
		errors.destroy_error(err)
		assert false
	}
	mut batch := bb.finish() or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert large.used() == used_after_build

	mut sl := batch.slice(0, 1) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert large.used() == used_after_build
	mut exp := export_arrow_batch(&sl) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert large.used() == used_after_build
	batch.destroy()
	assert large.used() == used_after_build
	sl.destroy()
	assert large.used() == used_after_build
	exp.release()
	assert large.used() == 0
}

fn worker_read_slice(sl_in Batch) {
	mut sl := sl_in
	col := sl.column[i64]('id') or {
		errors.destroy_error(err)
		sl.destroy()
		assert false
		return
	}
	assert col.len() == 1
	v, ok := col.at(0) or {
		errors.destroy_error(err)
		sl.destroy()
		assert false
		return
	}
	assert ok && v >= 100
	sl.destroy()
}

fn test_concurrent_slice_refcount_tsan() {
	mut s := make_test_schema() or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		s.destroy()
	}
	mut bb := new_batch_builder(&s, BatchConfig{
		max_rows:   4
		nan_policy: .allow_nan
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		bb.destroy()
	}
	for i := 0; i < 4; i++ {
		bb.append_i64(0, i64(100 + i)) or {
			errors.destroy_error(err)
			assert false
		}
		bb.append_f32(1, f32(i)) or {
			errors.destroy_error(err)
			assert false
		}
	}
	mut batch := own_slot[Batch]()
	unsafe {
		*batch = bb.finish() or {
			errors.destroy_error(err)
			drop_slot(batch)
			assert false
			return
		}
	}
	s0 := batch.slice(0, 1) or {
		errors.destroy_error(err)
		assert false
		Batch{}
	}
	s1 := batch.slice(1, 1) or {
		errors.destroy_error(err)
		assert false
		Batch{}
	}
	s2 := batch.slice(2, 1) or {
		errors.destroy_error(err)
		assert false
		Batch{}
	}
	s3 := batch.slice(3, 1) or {
		errors.destroy_error(err)
		assert false
		Batch{}
	}
	batch.destroy()
	drop_slot(batch)

	threads := [
		spawn worker_read_slice(s0),
		spawn worker_read_slice(s1),
		spawn worker_read_slice(s2),
		spawn worker_read_slice(s3),
	]
	defer {
		unsafe { threads.wait() }
		unsafe { threads.free() }
	}
}

fn test_arrow_slice_export_import_roundtrip() ! {
	fields := [
		schema.FieldSpec{
			id:          1
			name:        'id'
			kind:        .i64_t
			requirement: .optional
		},
		schema.FieldSpec{
			id:          2
			name:        'flag'
			kind:        .bool_t
			requirement: .optional
		},
		schema.FieldSpec{
			id:          3
			name:        'tag'
			kind:        .string_t
			requirement: .optional
		},
		schema.FieldSpec{
			id:          4
			name:        'raw'
			kind:        .bytes_t
			requirement: .optional
		},
	]
	defer {
		unsafe { fields.free() }
	}
	mut sch := own_slot[schema.Schema]()
	unsafe {
		*sch = schema.new_schema('arrow_slice_t', schema.SchemaVersion{ major: 1 }, fields,
			schema.SchemaLimits{ max_fields: 8, max_name_bytes: 32 })!
	}
	defer {
		sch.destroy()
		drop_slot(sch)
	}
	mut bb := own_slot[BatchBuilder]()
	unsafe {
		*bb = new_batch_builder(sch, BatchConfig{
			max_rows:         6
			max_string_bytes: 128
			nan_policy:       .allow_nan
		})!
	}
	defer {
		bb.destroy()
		drop_slot(bb)
	}
	tags := ['t0', 't1', 't2', 't3', 't4', 't5']
	defer {
		unsafe { (&array(&tags)).free() }
	}
	for i in 0 .. 6 {
		if i == 3 {
			bb.append_null(0)!
			bb.append_null(1)!
			bb.append_null(2)!
			bb.append_null(3)!
		} else {
			bb.append_i64(0, i64(100 + i))!
			bb.append_bool(1, i % 2 == 0)!
			bb.append_string(2, tags[i])!
			bval := [u8(i), u8(i + 1)]
			bb.append_bytes(3, bval) or {
				unsafe { bval.free() }
				return err
			}
			unsafe { bval.free() }
		}
	}
	mut full := own_slot[Batch]()
	unsafe {
		*full = bb.finish()!
	}
	mut sl := own_slot[Batch]()
	unsafe {
		*sl = full.slice(2, 3) or {
			full.destroy()
			drop_slot(full)
			drop_slot(sl)
			return err
		}
	}
	full.destroy()
	drop_slot(full)
	defer {
		sl.destroy()
		drop_slot(sl)
	}

	// 1) .copy import of sliced batch (non-zero child offset)
	mut exp1 := own_slot[ArrowBatchExport]()
	unsafe {
		*exp1 = export_arrow_batch(sl) or {
			drop_slot(exp1)
			return err
		}
	}
	mut imp_copy := own_slot[Batch]()
	unsafe {
		*imp_copy = import_arrow_export(mut exp1, ArrowImportConfig{
			policy:        .copy
			nan_policy:    .allow_nan
			max_rows:      16
			max_bytes:     1 << 20
			schema_limits: schema.SchemaLimits{ max_fields: 8, max_name_bytes: 32 }
		}) or {
			exp1.destroy()
			drop_slot(exp1)
			drop_slot(imp_copy)
			return err
		}
	}
	drop_slot(exp1)
	defer {
		imp_copy.destroy()
		drop_slot(imp_copy)
	}
	assert imp_copy.row_count() == 3
	c_id := imp_copy.column[i64]('id')!
	v0, ok0 := c_id.at(0)!
	assert ok0 && v0 == 102
	_, ok1 := c_id.at(1)!
	assert !ok1
	c_tag := imp_copy.string_column('tag')!
	s2, oks2 := c_tag.at(2)!
	assert oks2
	assert s2.len() == 2 && (s2.byte_at(0)!) == `t` && (s2.byte_at(1)!) == `4`

	// 2) .zero_copy_adopt import of sliced batch (non-zero child offset)
	mut exp2 := own_slot[ArrowBatchExport]()
	unsafe {
		*exp2 = export_arrow_batch(sl) or {
			drop_slot(exp2)
			return err
		}
	}
	mut imp_zc := own_slot[Batch]()
	unsafe {
		*imp_zc = import_arrow_export(mut exp2, ArrowImportConfig{
			policy:        .zero_copy_adopt
			nan_policy:    .allow_nan
			max_rows:      16
			max_bytes:     1 << 20
			schema_limits: schema.SchemaLimits{ max_fields: 8, max_name_bytes: 32 }
		}) or {
			exp2.destroy()
			drop_slot(exp2)
			drop_slot(imp_zc)
			return err
		}
	}
	drop_slot(exp2)
	defer {
		imp_zc.destroy()
		drop_slot(imp_zc)
	}
	assert imp_zc.row_count() == 3
	c_flag := imp_zc.bool_column('flag')!
	b0, okb0 := c_flag.at(0)!
	assert okb0 && b0 == true
	c_raw := imp_zc.bytes_column('raw')!
	r2, okr2 := c_raw.at(2)!
	assert okr2 && r2.len() == 2 && (r2.at(0) or { u8(255) }) == 4
}

fn test_arrow_import_contradictory_null_count_rejected() ! {
	fields := [
		schema.FieldSpec{
			id:          1
			name:        'id'
			kind:        .i64_t
			requirement: .optional
		},
	]
	defer {
		unsafe { fields.free() }
	}
	mut sch := own_slot[schema.Schema]()
	unsafe {
		*sch = schema.new_schema('arrow_nc', schema.SchemaVersion{ major: 1 }, fields,
			schema.SchemaLimits{ max_fields: 4, max_name_bytes: 16 })!
	}
	defer {
		sch.destroy()
		drop_slot(sch)
	}
	mut bb := own_slot[BatchBuilder]()
	unsafe {
		*bb = new_batch_builder(sch, BatchConfig{
			max_rows:         4
			max_string_bytes: 32
			nan_policy:       .allow_nan
		})!
	}
	defer {
		bb.destroy()
		drop_slot(bb)
	}
	bb.append_i64(0, 10)!
	bb.append_i64(0, 20)!
	mut batch := own_slot[Batch]()
	unsafe {
		*batch = bb.finish()!
	}
	defer {
		batch.destroy()
		drop_slot(batch)
	}
	mut exp := own_slot[ArrowBatchExport]()
	unsafe {
		*exp = export_arrow_batch(batch)!
	}
	defer {
		exp.release()
		drop_slot(exp)
	}
	// Mutate child array null_count to 1 when actual bitmap/validity has 0 nulls
	child_a := C.query_arrow_array_child_at(exp.c_array, 0)
	mut mut_ca := unsafe { child_a }
	mut_ca.null_count = 1
	if mut imp := import_arrow_batch(mut exp.c_schema, mut exp.c_array, ArrowImportConfig{
		policy:        .copy
		nan_policy:    .allow_nan
		max_rows:      8
		max_bytes:     1 << 16
		schema_limits: schema.SchemaLimits{ max_fields: 4, max_name_bytes: 16 }
	})
	{
		imp.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_arrow_abi
		errors.destroy_error(err)
	}
	// Export must NOT have been released on error
	assert C.query_arrow_array_is_released(exp.c_array) == 0

	// Mutate parent offset > max_i32 (must fail with err_overflow BEFORE scanning validity bitmap)
	mut_ca.null_count = 0
	mut mut_pa := unsafe { exp.c_array }
	mut_pa.offset = i64(max_i32) + 1
	if mut imp2 := import_arrow_batch(mut exp.c_schema, mut exp.c_array, ArrowImportConfig{
		policy:        .copy
		nan_policy:    .allow_nan
		max_rows:      8
		max_bytes:     1 << 16
		schema_limits: schema.SchemaLimits{ max_fields: 4, max_name_bytes: 16 }
	})
	{
		imp2.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_overflow
		errors.destroy_error(err)
	}
	assert C.query_arrow_array_is_released(exp.c_array) == 0
	mut_pa.offset = 0
}

fn test_arrow_field_id_metadata_roundtrip_swapped_and_stripped() ! {
	fields := [
		schema.FieldSpec{
			id:          10
			name:        'alpha'
			kind:        .i64_t
			requirement: .required
		},
		schema.FieldSpec{
			id:          42
			name:        'beta'
			kind:        .f64_t
			requirement: .optional
		},
	]
	defer {
		unsafe { fields.free() }
	}
	mut s := schema.new_schema('custom_ids', schema.SchemaVersion{ major: 1 }, fields,
		schema.SchemaLimits{
			max_fields:     8
			max_name_bytes: 32
		})!
	defer {
		s.destroy()
	}
	mut bb := new_batch_builder(&s, BatchConfig{
		max_rows:   6
		nan_policy: .allow_nan
	})!
	defer {
		bb.destroy()
	}
	bb.append_i64(0, 100)!
	bb.append_f64(1, 1.25)!
	bb.append_i64(0, 200)!
	bb.append_null(1)!
	bb.append_i64(0, 300)!
	bb.append_f64(1, 3.75)!
	bb.append_i64(0, 400)!
	bb.append_f64(1, 4.5)!
	mut full := bb.finish()!
	defer {
		full.destroy()
	}
	// Use offset > 0 slice with NULLs.
	mut sl := full.slice(1, 3)!
	defer {
		sl.destroy()
	}

	// 1) Default .positional preserves 0.1.0 sequential IDs 1..2.
	mut exp_pos := export_arrow_batch(&sl)!
	defer {
		exp_pos.release()
	}
	mut imp_pos := import_arrow_export(mut exp_pos, ArrowImportConfig{
		policy:        .zero_copy_adopt
		nan_policy:    .allow_nan
		max_rows:      16
		max_bytes:     1 << 16
		schema_limits: schema.SchemaLimits{ max_fields: 8, max_name_bytes: 32 }
	})!
	defer {
		imp_pos.destroy()
	}
	assert imp_pos.field_at(0)!.id == 1
	assert imp_pos.field_at(1)!.id == 2

	// 2) .preserve_required round-trips custom IDs 10 and 42 under both .zero_copy_adopt and .copy.
	mut exp_zc := export_arrow_batch(&sl)!
	defer {
		exp_zc.release()
	}
	mut imp_zc := import_arrow_export(mut exp_zc, ArrowImportConfig{
		policy:          .zero_copy_adopt
		nan_policy:      .allow_nan
		max_rows:        16
		max_bytes:       1 << 16
		schema_limits:   schema.SchemaLimits{ max_fields: 8, max_name_bytes: 32 }
		field_id_policy: .preserve_required
	})!
	defer {
		imp_zc.destroy()
	}
	assert imp_zc.field_at(0)!.id == 10 && imp_zc.field_at(0)!.name == 'alpha'
	assert imp_zc.field_at(1)!.id == 42 && imp_zc.field_at(1)!.name == 'beta'
	a0, ok_a0 := imp_zc.column[i64]('alpha')!.at(0)!
	assert ok_a0 && a0 == 200
	_, ok_b0 := imp_zc.column[f64]('beta')!.at(0)!
	assert !ok_b0
	b1, ok_b1 := imp_zc.column[f64]('beta')!.at(1)!
	assert ok_b1 && b1 == 3.75

	// 3) Swapped Arrow child order: child 0 = beta (field_id=42), child 1 = alpha (field_id=10).
	// Verify canonical ascending-id schema aligns new_cols[0] -> alpha (10), new_cols[1] -> beta (42)
	// under BOTH .zero_copy_adopt and .copy with offset > 0 and NULLs.
	pols := [ArrowImportPolicy.zero_copy_adopt, .copy]
	defer {
		unsafe { pols.free() }
	}
	for pol in pols {
		mut exp_sw := export_arrow_batch(&sl)!
		c0_s := C.query_arrow_schema_child_at(exp_sw.c_schema, 0)
		c1_s := C.query_arrow_schema_child_at(exp_sw.c_schema, 1)
		C.query_arrow_set_schema_child_at(exp_sw.c_schema, 0, c1_s)
		C.query_arrow_set_schema_child_at(exp_sw.c_schema, 1, c0_s)
		c0_a := C.query_arrow_array_child_at(exp_sw.c_array, 0)
		c1_a := C.query_arrow_array_child_at(exp_sw.c_array, 1)
		C.query_arrow_set_array_child_at(exp_sw.c_array, 0, c1_a)
		C.query_arrow_set_array_child_at(exp_sw.c_array, 1, c0_a)

		mut imp_sw := import_arrow_export(mut exp_sw, ArrowImportConfig{
			policy:          pol
			nan_policy:      .allow_nan
			max_rows:        16
			max_bytes:       1 << 16
			schema_limits:   schema.SchemaLimits{ max_fields: 8, max_name_bytes: 32 }
			field_id_policy: .preserve_required
		})!
		assert imp_sw.field_at(0)!.id == 10 && imp_sw.field_at(0)!.name == 'alpha'
		assert imp_sw.field_at(1)!.id == 42 && imp_sw.field_at(1)!.name == 'beta'
		va0, oka0 := imp_sw.column_at[i64](0)!.at(0)!
		va2, oka2 := imp_sw.column_at[i64](0)!.at(2)!
		assert oka0 && va0 == 200 && oka2 && va2 == 400
		_, okb0 := imp_sw.column_at[f64](1)!.at(0)!
		vb1, okb1 := imp_sw.column_at[f64](1)!.at(1)!
		assert !okb0 && okb1 && vb1 == 3.75
		imp_sw.destroy()
		exp_sw.release()
	}

	// 4) Stripped metadata fails closed under .preserve_required (leaving caller export live)
	// and falls back to positional under .preserve_if_present.
	mut exp_strip := export_arrow_batch(&sl)!
	defer {
		exp_strip.release()
	}
	mut cs0 := unsafe { C.query_arrow_schema_child_at(exp_strip.c_schema, 0) }
	if cs0.metadata != unsafe { nil } {
		unsafe { C.query_arrow_free(voidptr(cs0.metadata)) }
		cs0.metadata = unsafe { nil }
	}
	if mut bad := import_arrow_export(mut exp_strip, ArrowImportConfig{
		policy:          .copy
		nan_policy:      .allow_nan
		max_rows:        16
		max_bytes:       1 << 16
		schema_limits:   schema.SchemaLimits{ max_fields: 8, max_name_bytes: 32 }
		field_id_policy: .preserve_required
	})
	{
		bad.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_arrow_abi
		errors.destroy_error(err)
	}
	assert exp_strip.is_valid()
	mut imp_fallback := import_arrow_export(mut exp_strip, ArrowImportConfig{
		policy:          .copy
		nan_policy:      .allow_nan
		max_rows:        16
		max_bytes:       1 << 16
		schema_limits:   schema.SchemaLimits{ max_fields: 8, max_name_bytes: 32 }
		field_id_policy: .preserve_if_present
	})!
	defer {
		imp_fallback.destroy()
	}
	assert imp_fallback.field_at(0)!.id == 1 && imp_fallback.field_at(1)!.id == 42
}

fn test_arrow_field_id_metadata_corrupt_and_limits() ! {
	// Valid roundtrip via public encode/decode helpers
	mut enc := encode_arrow_field_id_metadata(42)!
	defer {
		unsafe { enc.free() }
	}
	fid, found := decode_arrow_field_id_metadata(enc, 16, 256)!
	assert found && fid == 42

	// Reject unset field_id_policy and non-positive metadata limits
	if _ := (ArrowImportConfig{
		policy:          .copy
		nan_policy:      .allow_nan
		max_rows:        4
		max_bytes:       1024
		schema_limits:   schema.SchemaLimits{ max_fields: 4, max_name_bytes: 16 }
		field_id_policy: .unset
	}).validate()
	{
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}
	if _ := (ArrowImportConfig{
		policy:             .copy
		nan_policy:         .allow_nan
		max_rows:           4
		max_bytes:          1024
		schema_limits:      schema.SchemaLimits{ max_fields: 4, max_name_bytes: 16 }
		max_metadata_pairs: 0
	}).validate()
	{
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}

	// Trailing bytes rejected
	mut trailing := []u8{len: enc.len + 1, cap: enc.len + 1}
	defer {
		unsafe { trailing.free() }
	}
	unsafe { vmemcpy(trailing.data, enc.data, enc.len) }
	if _, _ := decode_arrow_field_id_metadata(trailing, 16, 256) {
		assert false
	} else {
		assert errors.code_of(err) == err_arrow_abi
		errors.destroy_error(err)
	}

	// Negative pair count rejected
	mut neg_pairs := []u8{len: 4, cap: 4}
	defer {
		unsafe { neg_pairs.free() }
	}
	write_i32_native(unsafe { &u8(neg_pairs.data) }, 0, i32(-1))
	if _, _ := decode_arrow_field_id_metadata(neg_pairs, 16, 256) {
		assert false
	} else {
		assert errors.code_of(err) == err_arrow_abi
		errors.destroy_error(err)
	}

	// Duplicate keys rejected
	key := arrow_field_id_metadata_key
	dup_len := 4 + 2 * (4 + key.len + 4 + 1)
	mut dup := []u8{len: dup_len, cap: dup_len}
	defer {
		unsafe { dup.free() }
	}
	dbase := unsafe { &u8(dup.data) }
	write_i32_native(dbase, 0, i32(2))
	mut off := 4
	for _ in 0 .. 2 {
		write_i32_native(dbase, off, i32(key.len))
		off += 4
		unsafe { vmemcpy(voidptr(u64(dbase) + u64(off)), key.str, key.len) }
		off += key.len
		write_i32_native(dbase, off, i32(1))
		off += 4
		dup[off] = `7`
		off++
	}
	if _, _ := decode_arrow_field_id_metadata(dup, 16, 256) {
		assert false
	} else {
		assert errors.code_of(err) == err_arrow_abi
		errors.destroy_error(err)
	}

	// Non-canonical / zero / overflow field_id rejected
	mut bad_zero := encode_arrow_field_id_metadata(1)!
	defer {
		unsafe { bad_zero.free() }
	}
	bad_zero[bad_zero.len - 1] = `0`
	if _, _ := decode_arrow_field_id_metadata(bad_zero, 16, 256) {
		assert false
	} else {
		assert errors.code_of(err) == err_arrow_abi
		errors.destroy_error(err)
	}

	// Exceeding max_metadata_bytes rejected with err_limit_exceeded
	if _, _ := decode_arrow_field_id_metadata(enc, 16, 8) {
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}
}

fn test_compact_mask_and_validity_word_on_sliced_batch() ! {
	fields := [
		schema.FieldSpec{ id: 1, name: 'i', kind: .i64_t, requirement: .optional },
		schema.FieldSpec{ id: 2, name: 'b', kind: .bool_t, requirement: .optional },
		schema.FieldSpec{ id: 3, name: 's', kind: .string_t, requirement: .optional },
	]
	defer {
		unsafe { fields.free() }
	}
	mut sch := schema.new_schema('cmask', schema.SchemaVersion{ major: 1 }, fields,
		schema.SchemaLimits{ max_fields: 8, max_name_bytes: 16 })!
	defer {
		sch.destroy()
	}
	total := 150
	mut bb := new_batch_builder(&sch, BatchConfig{
		max_rows:         total
		max_string_bytes: 1024
		nan_policy:       .allow_nan
	})!
	defer {
		bb.destroy()
	}
	for r in 0 .. total {
		if r % 5 == 0 {
			bb.append_null(0)!
		} else {
			bb.append_i64(0, i64(r * 10))!
		}
		if r % 7 == 0 {
			bb.append_null(1)!
		} else {
			bb.append_bool(1, (r % 3) == 0)!
		}
		if r % 4 == 0 {
			bb.append_null(2)!
		} else if (r & 1) == 0 {
			bb.append_string(2, 'ev')!
		} else {
			bb.append_string(2, 'odd')!
		}
	}
	mut full := bb.finish()!
	defer {
		full.destroy()
	}
	// Non-byte-aligned offset (3) spanning 3 u64 words (133 rows).
	mut sl := full.slice(3, 133)!
	defer {
		sl.destroy()
	}
	iv := sl.column[i64]('i')!
	bv := sl.bool_column('b')!
	sv := sl.string_column('s')!
	for r in 0 .. 133 {
		wi := r >> 6
		bit := u64(1) << u64(r & 63)
		_, ok_i := iv.at(r)!
		assert ((iv.validity_word(wi) & bit) != 0) == ok_i
		bval, ok_b := bv.at(r)!
		assert ((bv.validity_word(wi) & bit) != 0) == ok_b
		if ok_b {
			assert ((bv.bits_word(wi) & bit) != 0) == bval
		}
		_, ok_s := sv.at(r)!
		assert ((sv.validity_word(wi) & bit) != 0) == ok_s
	}

	// Compare compact_mask against Selection.compact oracle (with dirty high bits in last word!).
	mut mask := []u64{len: 3, cap: 3}
	mut sel_idx := []int{cap: 133}
	defer {
		unsafe {
			mask.free()
			sel_idx.free()
		}
	}
	for r in 0 .. 133 {
		if r % 3 == 1 {
			mask[r >> 6] |= u64(1) << u64(r & 63)
			sel_idx << r
		}
	}
	// Pollute trailing bits >= 133 in word 2 to prove strict tail masking.
	mask[2] |= u64(0xffffffffffff0000)

	mut by_mask := sl.compact_mask(mask)!
	defer {
		by_mask.destroy()
	}
	mut sel := new_selection(sel_idx, 133, .preserve_order)!
	defer {
		sel.destroy()
	}
	mut by_sel := sel.compact(&sl, .preserve_order)!
	defer {
		by_sel.destroy()
	}
	assert by_mask.row_count() == by_sel.row_count()
	for r in 0 .. by_sel.row_count() {
		v1, o1 := by_mask.column_at[i64](0)!.at(r)!
		v2, o2 := by_sel.column_at[i64](0)!.at(r)!
		assert o1 == o2 && v1 == v2
		b1, ob1 := by_mask.bool_column_at(1)!.at(r)!
		b2, ob2 := by_sel.bool_column_at(1)!.at(r)!
		assert ob1 == ob2 && b1 == b2
		t1, os1 := by_mask.string_column_at(2)!.at(r)!
		t2, os2 := by_sel.string_column_at(2)!.at(r)!
		assert os1 == os2 && (!os1 || t1.equals(t2))
	}

	// All-ones mask takes O(columns) zero-copy path.
	mut all_ones := []u64{len: 3, cap: 3, init: max_u64}
	defer {
		unsafe { all_ones.free() }
	}
	mut zc := sl.compact_mask(all_ones)!
	defer {
		zc.destroy()
	}
	assert zc.row_count() == 133
	assert zc.column_at[i64](0)!.values_view()!.address()! == sl.column_at[i64](0)!.values_view()!.address()!

	// Exact word-boundary sizes: 0, 64, and 65 rows.
	mut s0 := full.slice(0, 0)!
	defer { s0.destroy() }
	mut c0 := s0.compact_mask([]u64{})!
	defer { c0.destroy() }
	assert c0.row_count() == 0

	mut s64 := full.slice(1, 64)!
	defer { s64.destroy() }
	m64 := [u64(0x5555555555555555)]
	defer { unsafe { m64.free() } }
	mut c64 := s64.compact_mask(m64)!
	defer { c64.destroy() }
	assert c64.row_count() == 32

	mut s65 := full.slice(1, 65)!
	defer { s65.destroy() }
	m65 := [u64(0x0000000000000001), u64(0xffffffffffffffff)]
	defer { unsafe { m65.free() } }
	mut c65 := s65.compact_mask(m65)!
	defer { c65.destroy() }
	assert c65.row_count() == 2

	// Reject non-nullable Arrow child containing actual NULLs (consistent with Arrow spec).
	mut exp_nn := export_arrow_batch(&s64)!
	defer { exp_nn.release() }
	mut nn_c0 := unsafe { C.query_arrow_schema_child_at(exp_nn.c_schema, 0) }
	nn_c0.flags = 0
	if mut bad_nn := import_arrow_export(mut exp_nn, ArrowImportConfig{
		policy:        .copy
		nan_policy:    .allow_nan
		max_rows:      128
		max_bytes:     1 << 16
		schema_limits: schema.SchemaLimits{ max_fields: 8, max_name_bytes: 16 }
	}) {
		bad_nn.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_arrow_abi
		errors.destroy_error(err)
	}
	assert exp_nn.is_valid()
}

fn test_int_dictionary_collision_null_and_full_table_boundaries() ! {
	cfg := DictConfig{ max_entries: 3, max_rows: 5, seed: hash.HashSeed{ k0: 1, k1: 2 } }
	hb := hash.new_hash_builder(cfg.seed)
	start := hb.hash_i64(0) & 7
	mut collisions := [2]i64{}
	mut found := 0
	for candidate in 1 .. 128 {
		if hb.hash_i64(i64(candidate)) & 7 == start {
			collisions[found] = i64(candidate)
			found++
			if found == collisions.len {
				break
			}
		}
	}
	assert found == collisions.len
	mut input := new_column[i64](ColumnConfig{ max_rows: 5, nan_policy: .allow_nan, nullable: true })!
	defer {
		input.destroy()
	}
	input.append(0)!
	input.append(collisions[0])!
	input.append_null()!
	input.append(collisions[1])!
	input.append(collisions[0])!
	view := input.as_view()!
	mut dict := encode_i64_column(view, cfg)!
	defer {
		dict.destroy()
	}
	assert dict.dict_len() == 3 && dict.null_count() == 1
	want_codes := [i32(0), 1, 0, 2, 1]!
	want_values := [i64(0), collisions[0], 0, collisions[1], collisions[0]]!
	for r, want in want_codes {
		code, valid := dict.code_at(r)!
		value, value_valid := dict.value_at(r)!
		assert code == want && valid == (r != 2)
		assert value == want_values[r] && value_valid == valid
	}
	if mut excess := encode_i64_column(view, DictConfig{ ...cfg, max_entries: 2 }) {
		excess.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}
	// Force the defensive full-table path; public encoding sizes slots above the vocabulary bound.
	mut vocab := new_column[i64](ColumnConfig{ max_rows: 3, nan_policy: .allow_nan })!
	defer {
		vocab.destroy()
	}
	mut codes := memory.aligned[i32](5, arrow_alignment)!
	defer {
		codes.destroy()
	}
	mut valid := memory.aligned[u8](1, arrow_alignment)!
	defer {
		valid.destroy()
	}
	mut buckets := memory.buffer[i32](2)!
	defer {
		buckets.destroy()
	}
	if _, _ := encode_i64_loop(view, cfg, mut vocab, mut codes, mut valid, mut buckets) {
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}
	assert vocab.len() == 2
	v, ok := vocab.at(1)!
	assert ok && v == collisions[0]
}

fn test_string_dictionary_exact_utf8_byte_capacity() ! {
	mut input := new_string_column(ColumnConfig{
		max_rows:       4
		max_data_bytes: 3
		nan_policy:     .allow_nan
		nullable:       true
	})!
	defer {
		input.destroy()
	}
	input.append('')!
	input.append('界')!
	input.append_null()!
	input.append('')!
	view := input.as_view()!
	cfg := DictConfig{ max_entries: 2, max_rows: 4, max_dict_bytes: 3, seed: hash.HashSeed{ k0: 1, k1: 2 } }
	mut dict := encode_string_column(view, cfg)!
	defer {
		dict.destroy()
	}
	assert dict.dict_len() == 2 && dict.null_count() == 1
	empty, has_empty := dict.value_at(3)!
	text, has_text := dict.value_at(1)!
	_, has_null := dict.value_at(2)!
	assert has_empty && empty.equals_str('')
	assert has_text && text.equals_str('界')
	assert !has_null
	if mut excess := encode_string_column(view, DictConfig{ ...cfg, max_dict_bytes: 2 }) {
		excess.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}
}

fn test_ac56_dictionary_predicates_compact_remap_oracle() ! {
	// 1) StringDictionary: NULL, empty string "", UTF-8 multibyte, duplicates, all 6 DictCmpOps, range, in-set (<=8 & >8), compact, remap, merge.
	raw_vals := ['', 'alpha', 'beta', 'gamma', 'alpha', 'café', 'delta', 'beta', 'epsilon', 'zeta',
		'eta', 'theta', 'iota', 'kappa', 'lambda', 'mu']
	defer {
		unsafe { (&array(&raw_vals)).free() }
	}
	n := 80
	mut sc := own_slot[StringColumn]()
	unsafe {
		*sc = new_string_column(ColumnConfig{
			max_rows:       n
			max_data_bytes: 4096
			nan_policy:     .allow_nan
			nullable:       true
		})!
	}
	defer {
		sc.destroy()
		drop_slot(sc)
	}
	for r := 0; r < n; r++ {
		if r % 7 == 0 {
			sc.append_null()!
		} else {
			sc.append(raw_vals[r % raw_vals.len])!
		}
	}
	dcfg := DictConfig{
		max_entries:    64
		max_rows:       n * 2
		max_dict_bytes: 4096
		seed:           hash.HashSeed{ k0: 13, k1: 29 }
	}
	mut sd := own_slot[StringDictionary]()
	unsafe {
		*sd = encode_string_column(sc.as_view()!, dcfg)!
	}
	defer {
		sd.destroy()
		drop_slot(sd)
	}
	mut dec := sd.decode()!
	defer {
		dec.destroy()
	}

	// Verify all 6 DictCmpOps against decode() oracle (including empty string & NULL exclusion on .ne).
	ops := [DictCmpOp.eq, .ne, .lt, .le, .gt, .ge]
	targets := ['', 'beta', 'café', 'nonexistent']
	defer {
		unsafe {
			ops.free()
			(&array(&targets)).free()
		}
	}
	for op in ops {
		for tgt in targets {
			mut sel := sd.filter_cmp(op, tgt)!
			mut exp := []int{cap: n}
			defer {
				unsafe { exp.free() }
				sel.destroy()
			}
			for r := 0; r < n; r++ {
				ts, valid := dec.at(r)!
				if !valid {
					continue
				}
				cmp := raw_bytes_compare_str(ts.ptr, ts.byte_len, tgt)
				if eval_cmp_result(cmp, op) {
					exp << r
				}
			}
			assert sel.len() == exp.len
			for i := 0; i < exp.len; i++ {
				assert sel.at(i)! == exp[i]
			}
		}
	}

	// Verify filter_range across all 4 endpoint combinations.
	for li := 0; li < 2; li++ {
		lo_inc := li == 1
		for hi := 0; hi < 2; hi++ {
			hi_inc := hi == 1
			mut sel := sd.filter_range('beta', 'epsilon', lo_inc, hi_inc)!
			mut exp := []int{cap: n}
			defer {
				unsafe { exp.free() }
				sel.destroy()
			}
			for r := 0; r < n; r++ {
				ts, valid := dec.at(r)!
				if !valid {
					continue
				}
				c_lo := raw_bytes_compare_str(ts.ptr, ts.byte_len, 'beta')
				c_hi := raw_bytes_compare_str(ts.ptr, ts.byte_len, 'epsilon')
				lo_ok := if lo_inc { c_lo >= 0 } else { c_lo > 0 }
				hi_ok := if hi_inc { c_hi <= 0 } else { c_hi < 0 }
				if lo_ok && hi_ok {
					exp << r
				}
			}
			assert sel.len() == exp.len
			for i := 0; i < exp.len; i++ {
				assert sel.at(i)! == exp[i]
			}
		}
	}

	// Verify filter_in for both linear (<=8) and hash-set (>8) paths.
	in_small := ['', 'café', 'missing']
	in_large := ['alpha', 'beta', 'delta', 'eta', 'iota', 'kappa', 'mu', 'zeta', 'café', 'missing1',
		'missing2']
	defer {
		unsafe {
			(&array(&in_small)).free()
			(&array(&in_large)).free()
		}
	}
	for pass := 0; pass < 2; pass++ {
		tlist := if pass == 0 { in_small } else { in_large }
		mut sel := sd.filter_in(tlist)!
		mut exp := []int{cap: n}
		defer {
			unsafe { exp.free() }
			sel.destroy()
		}
		for r := 0; r < n; r++ {
			ts, valid := dec.at(r)!
			if !valid {
				continue
			}
			mut hit := false
			for t in tlist {
				if ts.equals_str(t) {
					hit = true
					break
				}
			}
			if hit {
				exp << r
			}
		}
		assert sel.len() == exp.len
		for i := 0; i < exp.len; i++ {
			assert sel.at(i)! == exp[i]
		}
	}

	// Verify compact_codes parity with decode().
	mut eq_sel := own_slot[Selection]()
	unsafe {
		*eq_sel = sd.filter_cmp(.le, 'delta')!
	}
	defer {
		eq_sel.destroy()
		drop_slot(eq_sel)
	}
	mut compacted := sd.compact_codes(eq_sel)!
	defer {
		compacted.destroy()
	}
	mut comp_dec := compacted.decode()!
	defer {
		comp_dec.destroy()
	}
	assert comp_dec.len() == eq_sel.len()
	for i := 0; i < eq_sel.len(); i++ {
		r := eq_sel.at(i)!
		t1, ok1 := comp_dec.at(i)!
		t2, ok2 := dec.at(r)!
		assert ok1 == ok2 && (!ok1 || t1.equals(t2))
	}

	// Verify build_string_dict_remap + apply_remap + merge_string_dictionaries (including duplicate vocab in from_parts).
	dv1 := ['b', 'a', 'b']
	c1 := [i32(0), 2, 1, 0]
	dv2 := ['a', 'c', 'b']
	c2 := [i32(1), 0, 2]
	defer {
		unsafe {
			(&array(&dv1)).free()
			c1.free()
			(&array(&dv2)).free()
			c2.free()
		}
	}
	mut vm1 := bitset.new_bit_set(4)!
	defer {
		vm1.destroy()
	}
	vm1.set(0)!
	vm1.set(2)!
	vm1.set(3)!
	mut d1 := string_dict_from_parts(dv1, c1, &vm1, dcfg)!
	defer {
		d1.destroy()
	}
	mut d2 := string_dict_from_parts(dv2, c2, unsafe { nil }, dcfg)!
	defer {
		d2.destroy()
	}
	mut merged := merge_string_dictionaries(&d1, &d2, dcfg)!
	defer {
		merged.destroy()
	}
	assert merged.len() == 7
	assert merged.dict_len() == 3
	mut mdec := merged.decode()!
	defer {
		mdec.destroy()
	}
	mut d1_dec := d1.decode()!
	mut d2_dec := d2.decode()!
	defer {
		d1_dec.destroy()
		d2_dec.destroy()
	}
	for r := 0; r < 4; r++ {
		t1, ok1 := mdec.at(r)!
		t2, ok2 := d1_dec.at(r)!
		assert ok1 == ok2 && (!ok1 || t1.equals(t2))
	}
	for r := 0; r < 3; r++ {
		t1, ok1 := mdec.at(4 + r)!
		t2, ok2 := d2_dec.at(r)!
		assert ok1 == ok2 && (!ok1 || t1.equals(t2))
	}

	mut rmap := build_string_dict_remap(&d1, &d2, dcfg.seed)!
	defer {
		rmap.destroy()
	}
	assert rmap.is_valid() && rmap.len() == 3
	mut remapped := d1.apply_remap(&d2, &rmap)!
	defer {
		remapped.destroy()
	}
	mut rdec := remapped.decode()!
	defer {
		rdec.destroy()
	}
	for r := 0; r < 4; r++ {
		t1, ok1 := rdec.at(r)!
		t2, ok2 := d1_dec.at(r)!
		assert ok1 == ok2 && (!ok1 || t1.equals(t2))
	}
	// Unmapped entry ('c' in d2 not present in d1) fails closed on apply_remap.
	mut rmap_partial := build_string_dict_remap(&d2, &d1, dcfg.seed)!
	defer {
		rmap_partial.destroy()
	}
	_, mapped_c := rmap_partial.map_code(1)!
	assert !mapped_c
	mc_a, mapped_a := rmap_partial.map_code(0)!
	assert mapped_a && mc_a == 1
	if mut bad_rm := d2.apply_remap(&d1, &rmap_partial) {
		bad_rm.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_dictionary
		errors.destroy_error(err)
	}
	rmap_partial.destroy()
	rmap_partial.destroy() // idempotent

	// Negative checks: .unset op, invalid UTF-8 target, uninitialized dictionary.
	if mut bad_op := sd.filter_cmp(.unset, 'a') {
		bad_op.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}
	bad_utf8_bytes := [u8(0xff), 0xfe]
	defer {
		unsafe { bad_utf8_bytes.free() }
	}
	bad_utf8 := unsafe { tos(&bad_utf8_bytes[0], 2) }
	if mut bad_u := sd.filter_cmp(.eq, bad_utf8) {
		bad_u.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_utf8
		errors.destroy_error(err)
	}
	empty_sd := StringDictionary{}
	if mut bad_init := empty_sd.filter_cmp(.eq, 'a') {
		bad_init.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}

	// 2) IntDictionary: extreme i64s, NULLs, all 6 DictCmpOps, range, in-set, compact, remap, merge.
	mut ic := own_slot[Column[i64]]()
	unsafe {
		*ic = new_column[i64](ColumnConfig{
			max_rows:   60
			nan_policy: .allow_nan
			nullable:   true
		})!
	}
	defer {
		ic.destroy()
		drop_slot(ic)
	}
	ivals := [min_i64, -100, -1, 0, 1, 42, 100, max_i64, 7, 8, 9, 10]
	defer {
		unsafe { ivals.free() }
	}
	for r := 0; r < 60; r++ {
		if r % 6 == 0 {
			ic.append_null()!
		} else {
			ic.append(ivals[r % ivals.len])!
		}
	}
	mut idict := encode_i64_column(ic.as_view()!, dcfg)!
	defer {
		idict.destroy()
	}
	mut idec := idict.decode()!
	defer {
		idec.destroy()
	}
	itargets := [min_i64, 0, 42, max_i64]
	defer {
		unsafe { itargets.free() }
	}
	for op in ops {
		for tgt in itargets {
			mut sel := idict.filter_cmp(op, tgt)!
			mut exp := []int{cap: 60}
			defer {
				unsafe { exp.free() }
				sel.destroy()
			}
			for r := 0; r < 60; r++ {
				v, valid := idec.at(r)!
				if !valid {
					continue
				}
				cmp := if v < tgt {
					-1
				} else if v > tgt {
					1
				} else {
					0
				}
				if eval_cmp_result(cmp, op) {
					exp << r
				}
			}
			assert sel.len() == exp.len
			for i := 0; i < exp.len; i++ {
				assert sel.at(i)! == exp[i]
			}
		}
	}
	mut isel_r := own_slot[Selection]()
	unsafe {
		*isel_r = idict.filter_range(-1, 42, true, false)!
	}
	defer {
		isel_r.destroy()
		drop_slot(isel_r)
	}
	mut icomp := idict.compact_codes(isel_r)!
	defer {
		icomp.destroy()
	}
	mut icomp_dec := icomp.decode()!
	defer {
		icomp_dec.destroy()
	}
	assert icomp_dec.len() == isel_r.len()
	for i := 0; i < isel_r.len(); i++ {
		v1, ok1 := icomp_dec.at(i)!
		v2, ok2 := idec.at(isel_r.at(i)!)!
		assert ok1 && ok2 && v1 == v2 && v1 >= -1 && v1 < 42
	}
	in_i_large := [min_i64, 0, 1, 7, 8, 9, 10, 42, 100, 9999]
	defer {
		unsafe { in_i_large.free() }
	}
	mut isel_in := idict.filter_in(in_i_large)!
	defer {
		isel_in.destroy()
	}
	assert isel_in.len() > 0
	mut imerged := merge_i64_dictionaries(&idict, &icomp, dcfg)!
	defer {
		imerged.destroy()
	}
	assert imerged.len() == idict.len() + icomp.len()
	mut irmap := build_i64_dict_remap(&icomp, &imerged, dcfg.seed)!
	defer {
		irmap.destroy()
	}
	mut iremapped := icomp.apply_remap(&imerged, &irmap)!
	defer {
		iremapped.destroy()
	}
	mut irem_dec := iremapped.decode()!
	defer {
		irem_dec.destroy()
	}
	assert irem_dec.len() == icomp_dec.len()
	for i := 0; i < icomp_dec.len(); i++ {
		v1, ok1 := irem_dec.at(i)!
		v2, ok2 := icomp_dec.at(i)!
		assert ok1 == ok2 && v1 == v2
	}

	// Verify vocabulary-bound DictRemap rejects swapped target vocabularies and cross-type remaps with 72111.
	va_ab := ['a', 'b']
	va_ba := ['b', 'a']
	vc_ab := [i32(0), 1]
	defer {
		unsafe {
			(&array(&va_ab)).free()
			(&array(&va_ba)).free()
			vc_ab.free()
		}
	}
	mut d_ab := string_dict_from_parts(va_ab, vc_ab, unsafe { nil }, dcfg)!
	mut d_ba := string_dict_from_parts(va_ba, vc_ab, unsafe { nil }, dcfg)!
	defer {
		d_ab.destroy()
		d_ba.destroy()
	}
	mut rm_id := build_string_dict_remap(&d_ab, &d_ab, dcfg.seed)!
	defer {
		rm_id.destroy()
	}
	if mut bad_swap := d_ab.apply_remap(&d_ba, &rm_id) {
		bad_swap.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_dictionary
		errors.destroy_error(err)
	}
	// Cross-type: integer DictRemap applied to StringDictionary fails closed with 72111.
	if mut bad_kind := d_ab.apply_remap(&d_ab, &irmap) {
		bad_kind.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_dictionary
		errors.destroy_error(err)
	}
}

struct StickyReleaseCounter {
mut:
	calls int
}

fn sticky_release_schema_no_clear(s &C.ArrowSchema) {
	if s != unsafe { nil } && s.private_data != unsafe { nil } {
		mut cnt := unsafe { &StickyReleaseCounter(s.private_data) }
		cnt.calls++
	}
	// Deliberately omits s.release = nil to verify double-release prevention.
}

fn sticky_release_array_no_clear(a &C.ArrowArray) {
	if a != unsafe { nil } && a.private_data != unsafe { nil } {
		mut cnt := unsafe { &StickyReleaseCounter(a.private_data) }
		cnt.calls++
	}
	// Deliberately omits a.release = nil to verify double-release prevention.
}

fn noop_release_schema_h(s &C.ArrowSchema) {
	C.query_arrow_set_schema_release(s, unsafe { nil })
}

fn noop_release_array_h(a &C.ArrowArray) {
	C.query_arrow_set_array_release(a, unsafe { nil })
}

fn test_hardening_arrow_abi_double_release_ubsan_and_validation() ! {
	// 0) Overflow-free bitmap_byte_len arithmetic across full [0, max_i32] domain.
	assert bitmap_byte_len(0) == 1
	assert bitmap_byte_len(1) == 1
	assert bitmap_byte_len(8) == 1
	assert bitmap_byte_len(9) == 2
	assert bitmap_byte_len(max_i32 - 7) == 268_435_455
	assert bitmap_byte_len(max_i32 - 6) == 268_435_456
	assert bitmap_byte_len(max_i32) == 268_435_456

	// 1) Buggy foreign release callbacks that forget to clear release = NULL must not double-release.
	mut scnt := StickyReleaseCounter{}
	mut acnt := StickyReleaseCounter{}
	mut ss := C.ArrowSchema{
		private_data: voidptr(&scnt)
	}
	mut sa := C.ArrowArray{
		private_data: voidptr(&acnt)
	}
	C.query_arrow_set_schema_release(&ss, sticky_release_schema_no_clear)
	C.query_arrow_set_array_release(&sa, sticky_release_array_no_clear)

	// Self-move must be a safe no-op and must NOT clear release.
	C.query_arrow_move_schema(&ss, &ss)
	C.query_arrow_move_array(&sa, &sa)
	assert C.query_arrow_schema_is_released(&ss) == 0
	assert C.query_arrow_array_is_released(&sa) == 0

	mut ss_ptr := &ss
	mut sa_ptr := &sa
	release_arrow_schema(mut ss_ptr)
	release_arrow_schema(mut ss_ptr)
	release_arrow_array(mut sa_ptr)
	release_arrow_array(mut sa_ptr)
	assert scnt.calls == 1
	assert acnt.calls == 1
	assert C.query_arrow_schema_is_released(&ss) != 0
	assert C.query_arrow_array_is_released(&sa) != 0

	// 2) Zero-row sliced Arrow string/bytes array with buf1 == NULL and a.offset > 0 must not trigger UBSan NULL+offset.
	fields := [
		schema.FieldSpec{ id: 1, name: 's', kind: .string_t, requirement: .optional },
		schema.FieldSpec{ id: 2, name: 'b', kind: .bytes_t, requirement: .optional },
	]
	defer {
		unsafe { fields.free() }
	}
	mut sch := own_slot[schema.Schema]()
	unsafe {
		*sch = schema.new_schema('h_arrow', schema.SchemaVersion{ major: 1 }, fields,
			schema.SchemaLimits{ max_fields: 8, max_name_bytes: 32 })!
	}
	defer {
		sch.destroy()
		drop_slot(sch)
	}
	mut bb := own_slot[BatchBuilder]()
	unsafe {
		*bb = new_batch_builder(sch, BatchConfig{
			max_rows:         4
			max_string_bytes: 64
			nan_policy:       .allow_nan
		})!
	}
	defer {
		bb.destroy()
		drop_slot(bb)
	}
	b1 := [u8(1), 2]
	b2 := [u8(3), 4]
	defer {
		unsafe {
			b1.free()
			b2.free()
		}
	}
	bb.append_string(0, 'hello')!
	bb.append_bytes(1, b1)!
	bb.append_string(0, 'world')!
	bb.append_bytes(1, b2)!
	mut base_b := own_slot[Batch]()
	unsafe {
		*base_b = bb.finish()!
	}
	defer {
		base_b.destroy()
		drop_slot(base_b)
	}

	icfg := ArrowImportConfig{
		policy:        .zero_copy_adopt
		nan_policy:    .allow_nan
		max_rows:      64
		max_bytes:     1 << 16
		schema_limits: schema.SchemaLimits{ max_fields: 8, max_name_bytes: 32 }
	}

	// Empty sliced Arrow array (a.offset = 2, a.length = 0, child buf1 = NULL, buf2 = NULL).
	mut exp_empty := own_slot[ArrowBatchExport]()
	unsafe {
		*exp_empty = export_arrow_batch(base_b)!
	}
	defer {
		exp_empty.release()
		drop_slot(exp_empty)
	}
	exp_empty.c_array.offset = 2
	exp_empty.c_array.length = 0
	mut c0_e := C.query_arrow_array_child_at(exp_empty.c_array, 0)
	mut c1_e := C.query_arrow_array_child_at(exp_empty.c_array, 1)
	C.query_arrow_set_buffer_at(c0_e, 1, unsafe { nil })
	C.query_arrow_set_buffer_at(c0_e, 2, unsafe { nil })
	C.query_arrow_set_buffer_at(c1_e, 1, unsafe { nil })
	C.query_arrow_set_buffer_at(c1_e, 2, unsafe { nil })
	mut empty_imp := import_arrow_export(mut exp_empty, icfg)!
	defer {
		empty_imp.destroy()
	}
	assert empty_imp.row_count() == 0
	sv_e := empty_imp.string_column_at(0)!
	bv_e := empty_imp.bytes_column_at(1)!
	assert sv_e.len() == 0 && sv_e.offsets_ptr == unsafe { nil }
	assert bv_e.len() == 0 && bv_e.offsets_ptr == unsafe { nil }

	// 2b) Non-empty Arrow string array with valid empty string "" + NULL and NULL data buffer (buf2 == nil)
	// under both .zero_copy_adopt and .copy exercises StringColumnView.at()/.value() nil-ptr empty-string path.
	pols_h := [ArrowImportPolicy.zero_copy_adopt, .copy]
	defer {
		unsafe { pols_h.free() }
	}
	for pol in pols_h {
		mut exp_es := own_slot[ArrowBatchExport]()
		unsafe {
			*exp_es = export_arrow_batch(base_b)!
		}
		defer {
			exp_es.release()
			drop_slot(exp_es)
		}
		mut z_offs := [i32(0), 0, 0]
		mut z_valid := [u8(0b0000_0001)] // row 0 valid (""), row 1 NULL
		defer {
			unsafe {
				z_offs.free()
				z_valid.free()
			}
		}
		mut c0_es := C.query_arrow_array_child_at(exp_es.c_array, 0)
		c0_es.length = 2
		c0_es.null_count = 1
		C.query_arrow_set_buffer_at(c0_es, 0, voidptr(z_valid.data))
		C.query_arrow_set_buffer_at(c0_es, 1, voidptr(z_offs.data))
		C.query_arrow_set_buffer_at(c0_es, 2, unsafe { nil })
		mut imp_es := import_arrow_export(mut exp_es, ArrowImportConfig{
			policy:        pol
			nan_policy:    .allow_nan
			max_rows:      64
			max_bytes:     1 << 16
			schema_limits: schema.SchemaLimits{ max_fields: 8, max_name_bytes: 32 }
		})!
		defer {
			imp_es.destroy()
		}
		sv_es := imp_es.string_column_at(0)!
		ts0, ok0 := sv_es.at(0)!
		assert ok0 && ts0.is_valid() && ts0.is_empty() && ts0.equals_str('')
		assert ts0.ptr == unsafe { nil }
		cloned0 := ts0.clone_string()!
		assert cloned0 == ''
		if v0 := sv_es.value(0) {
			assert v0.is_empty() && v0.equals_str('') && v0.ptr == unsafe { nil }
		} else {
			assert false
		}
		_, ok1 := sv_es.at(1)!
		assert !ok1
		assert sv_es.value(1) == none
	}

	// 3) Varwidth array with non-zero start offset [8, 8] and NULL data buffer (buf2 == nil) must fail closed with err_arrow_abi.
	mut exp_oob := own_slot[ArrowBatchExport]()
	unsafe {
		*exp_oob = export_arrow_batch(base_b)!
	}
	defer {
		exp_oob.release()
		drop_slot(exp_oob)
	}
	mut bad_offs := [i32(8), 8]
	defer {
		unsafe { bad_offs.free() }
	}
	exp_oob.c_array.length = 1
	mut c0_oob := C.query_arrow_array_child_at(exp_oob.c_array, 0)
	c0_oob.length = 1
	C.query_arrow_set_buffer_at(c0_oob, 1, voidptr(bad_offs.data))
	C.query_arrow_set_buffer_at(c0_oob, 2, unsafe { nil })
	if mut bad := import_arrow_export(mut exp_oob, icfg) {
		bad.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_arrow_abi
		errors.destroy_error(err)
	}
	assert exp_oob.is_valid()

	// 4) Malformed Arrow ABI structural invariants must all fail closed with err_arrow_abi leaving export untouched.
	mut exp_m := own_slot[ArrowBatchExport]()
	unsafe {
		*exp_m = export_arrow_batch(base_b)!
	}
	defer {
		exp_m.release()
		drop_slot(exp_m)
	}
	// 4a) Parent null_count < -1
	exp_m.c_array.null_count = -2
	if mut bad := import_arrow_export(mut exp_m, icfg) {
		bad.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_arrow_abi
		errors.destroy_error(err)
	}
	exp_m.c_array.null_count = 0
	assert exp_m.is_valid()

	// 4b) Parent n_buffers < 0 and > 1
	orig_pbufs := exp_m.c_array.n_buffers
	exp_m.c_array.n_buffers = -1
	if mut bad := import_arrow_export(mut exp_m, icfg) {
		bad.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_arrow_abi
		errors.destroy_error(err)
	}
	exp_m.c_array.n_buffers = 2
	if mut bad := import_arrow_export(mut exp_m, icfg) {
		bad.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_arrow_abi
		errors.destroy_error(err)
	}
	exp_m.c_array.n_buffers = orig_pbufs

	// 4c) Child n_buffers != expected (both insufficient=2 and excess=5 on string child)
	mut c0_m := C.query_arrow_array_child_at(exp_m.c_array, 0)
	c0_m.n_buffers = 2
	if mut bad := import_arrow_export(mut exp_m, icfg) {
		bad.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_arrow_abi
		errors.destroy_error(err)
	}
	c0_m.n_buffers = 5
	if mut bad := import_arrow_export(mut exp_m, icfg) {
		bad.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_arrow_abi
		errors.destroy_error(err)
	}
	c0_m.n_buffers = 3

	// 4d) Leaf child schema/array with n_children != 0
	mut cs0_m := C.query_arrow_schema_child_at(exp_m.c_schema, 0)
	cs0_m.n_children = 1
	if mut bad_s := validate_arrow_schema(exp_m.c_schema, icfg) {
		bad_s.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_arrow_abi
		errors.destroy_error(err)
	}
	if mut bad := import_arrow_export(mut exp_m, icfg) {
		bad.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_arrow_abi
		errors.destroy_error(err)
	}
	cs0_m.n_children = 0

	c0_m.n_children = -1
	if mut bad := import_arrow_export(mut exp_m, icfg) {
		bad.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_arrow_abi
		errors.destroy_error(err)
	}
	c0_m.n_children = 0

	// 4e) Child offset + length overflow
	orig_clen := c0_m.length
	orig_coff := c0_m.offset
	c0_m.offset = max_i64
	c0_m.length = 2
	if mut bad := import_arrow_export(mut exp_m, icfg) {
		bad.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_overflow
		errors.destroy_error(err)
	}
	c0_m.offset = orig_coff
	c0_m.length = orig_clen

	// 4f) Isolated synthetic tests for nil buffers pointers (child and parent independently).
	mut f_child_s := C.ArrowSchema{
		format: &char(c'l')
		name:   &char(c'x')
		flags:  0
	}
	C.query_arrow_set_schema_release(&f_child_s, noop_release_schema_h)
	mut f_child_s_ptr := &f_child_s
	mut f_root_s := C.ArrowSchema{
		format:     &char(c'+s')
		name:       &char(c'')
		n_children: 1
		children:   &f_child_s_ptr
	}
	C.query_arrow_set_schema_release(&f_root_s, noop_release_schema_h)

	// Child has n_buffers = 2 with buffers == NULL (parent has valid n_buffers = 1 with non-null buffers).
	p_bufs := C.query_arrow_alloc_buffers(1)
	defer {
		unsafe { C.query_arrow_free(voidptr(p_bufs)) }
	}
	mut f_child_a := C.ArrowArray{
		length:     0
		null_count: 0
		offset:     0
		n_buffers:  2 // buffers == NULL!
	}
	C.query_arrow_set_array_release(&f_child_a, noop_release_array_h)
	mut f_child_a_ptr := &f_child_a
	mut f_root_a := C.ArrowArray{
		length:     0
		null_count: 0
		offset:     0
		n_children: 1
		children:   &f_child_a_ptr
	}
	C.query_arrow_assign_buffers(&f_root_a, p_bufs, 1)
	C.query_arrow_set_array_release(&f_root_a, noop_release_array_h)
	mut frs_ptr := &f_root_s
	mut fra_ptr := &f_root_a
	if mut bad := import_arrow_batch(mut frs_ptr, mut fra_ptr, icfg) {
		bad.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_arrow_abi
		errors.destroy_error(err)
	}
	assert C.query_arrow_schema_is_released(&f_root_s) == 0
	assert C.query_arrow_array_is_released(&f_root_a) == 0

	// Parent has n_buffers = 1 with buffers == NULL (while child has valid non-null buffers).
	c_bufs := C.query_arrow_alloc_buffers(2)
	defer {
		unsafe { C.query_arrow_free(voidptr(c_bufs)) }
	}
	C.query_arrow_assign_buffers(&f_child_a, c_bufs, 2)
	mut f_root_a_pnil := C.ArrowArray{
		length:     0
		null_count: 0
		offset:     0
		n_buffers:  1 // buffers == NULL!
		n_children: 1
		children:   &f_child_a_ptr
	}
	C.query_arrow_set_array_release(&f_root_a_pnil, noop_release_array_h)
	mut frap_ptr := &f_root_a_pnil
	if mut bad := import_arrow_batch(mut frs_ptr, mut frap_ptr, icfg) {
		bad.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_arrow_abi
		errors.destroy_error(err)
	}
	assert C.query_arrow_schema_is_released(&f_root_s) == 0
	assert C.query_arrow_array_is_released(&f_root_a_pnil) == 0

	// 4g) Arrow max_bytes preflight accounts for present validity bitmap BEFORE scanning float NaN payload
	// (1-row f64 with bitmap = 9 bytes: max_bytes=8 must return err_limit_exceeded even with NaN + .reject_nan;
	// max_bytes=9 reaches NaN check -> err_non_finite for NaN and succeeds for finite value).
	f64_fields := [
		schema.FieldSpec{ id: 1, name: 'x', kind: .f64_t, requirement: .optional },
	]
	defer {
		unsafe { f64_fields.free() }
	}
	mut f64_sch := own_slot[schema.Schema]()
	unsafe {
		*f64_sch = schema.new_schema('f64_lim', schema.SchemaVersion{ major: 1 }, f64_fields,
			schema.SchemaLimits{ max_fields: 4, max_name_bytes: 16 })!
	}
	defer {
		f64_sch.destroy()
		drop_slot(f64_sch)
	}
	mut f64_bb := own_slot[BatchBuilder]()
	unsafe {
		*f64_bb = new_batch_builder(f64_sch, BatchConfig{
			max_rows:   1
			nan_policy: .allow_nan
		})!
	}
	defer {
		f64_bb.destroy()
		drop_slot(f64_bb)
	}
	f64_bb.append_f64(0, math.nan())!
	mut nan_b := own_slot[Batch]()
	unsafe {
		*nan_b = f64_bb.finish()!
	}
	defer {
		nan_b.destroy()
		drop_slot(nan_b)
	}
	mut f64_fin_bb := own_slot[BatchBuilder]()
	unsafe {
		*f64_fin_bb = new_batch_builder(f64_sch, BatchConfig{
			max_rows:   1
			nan_policy: .allow_nan
		})!
	}
	defer {
		f64_fin_bb.destroy()
		drop_slot(f64_fin_bb)
	}
	f64_fin_bb.append_f64(0, 1.5)!
	mut fin_b := own_slot[Batch]()
	unsafe {
		*fin_b = f64_fin_bb.finish()!
	}
	defer {
		fin_b.destroy()
		drop_slot(fin_b)
	}
	mut all_valid_bm := [u8(0b0000_0001)]
	defer {
		unsafe { all_valid_bm.free() }
	}
	for pol in pols_h {
		mut exp_nan := own_slot[ArrowBatchExport]()
		unsafe {
			*exp_nan = export_arrow_batch(nan_b)!
		}
		defer {
			exp_nan.release()
			drop_slot(exp_nan)
		}
		mut c0_nan := C.query_arrow_array_child_at(exp_nan.c_array, 0)
		C.query_arrow_set_buffer_at(c0_nan, 0, voidptr(all_valid_bm.data))
		// 1 byte under minimum (8B f64 + 1B bitmap = 9B) must fail err_limit_exceeded BEFORE NaN check.
		if mut bad := import_arrow_export(mut exp_nan, ArrowImportConfig{
			policy:        pol
			nan_policy:    .reject_nan
			max_rows:      4
			max_bytes:     8
			schema_limits: schema.SchemaLimits{ max_fields: 4, max_name_bytes: 16 }
		}) {
			bad.destroy()
			assert false
		} else {
			assert errors.code_of(err) == err_limit_exceeded
			errors.destroy_error(err)
		}
		assert exp_nan.is_valid()
		// Exact 9-byte limit passes preflight and hits NaN rejection.
		if mut bad := import_arrow_export(mut exp_nan, ArrowImportConfig{
			policy:        pol
			nan_policy:    .reject_nan
			max_rows:      4
			max_bytes:     9
			schema_limits: schema.SchemaLimits{ max_fields: 4, max_name_bytes: 16 }
		}) {
			bad.destroy()
			assert false
		} else {
			assert errors.code_of(err) == err_non_finite
			errors.destroy_error(err)
		}
		assert exp_nan.is_valid()

		// Finite 1-row f64 with present bitmap succeeds at exact max_bytes = 9.
		mut exp_fin := own_slot[ArrowBatchExport]()
		unsafe {
			*exp_fin = export_arrow_batch(fin_b)!
		}
		defer {
			exp_fin.release()
			drop_slot(exp_fin)
		}
		mut c0_fin := C.query_arrow_array_child_at(exp_fin.c_array, 0)
		C.query_arrow_set_buffer_at(c0_fin, 0, voidptr(all_valid_bm.data))
		mut imp_fin := import_arrow_export(mut exp_fin, ArrowImportConfig{
			policy:        pol
			nan_policy:    .reject_nan
			max_rows:      4
			max_bytes:     9
			schema_limits: schema.SchemaLimits{ max_fields: 4, max_name_bytes: 16 }
		})!
		defer {
			imp_fin.destroy()
		}
		fv, fok := imp_fin.column_at[f64](0)!.at(0)!
		assert fok && fv == 1.5

		// Parent validity bitmap scan also runs after child max_bytes preflight:
		// 1-row f64 (8B) with parent bitmap null + null_count=-1 returns err_limit_exceeded at max_bytes=4,
		// and err_arrow_unsupported at max_bytes=16.
		mut exp_pnull := own_slot[ArrowBatchExport]()
		unsafe {
			*exp_pnull = export_arrow_batch(fin_b)!
		}
		defer {
			exp_pnull.release()
			drop_slot(exp_pnull)
		}
		mut pnull_bm := [u8(0)]
		defer {
			unsafe { pnull_bm.free() }
		}
		exp_pnull.c_array.null_count = -1
		C.query_arrow_set_buffer_at(exp_pnull.c_array, 0, voidptr(pnull_bm.data))
		if mut bad := import_arrow_export(mut exp_pnull, ArrowImportConfig{
			policy:        pol
			nan_policy:    .allow_nan
			max_rows:      4
			max_bytes:     4
			schema_limits: schema.SchemaLimits{ max_fields: 4, max_name_bytes: 16 }
		}) {
			bad.destroy()
			assert false
		} else {
			assert errors.code_of(err) == err_limit_exceeded
			errors.destroy_error(err)
		}
		assert exp_pnull.is_valid()
		if mut bad := import_arrow_export(mut exp_pnull, ArrowImportConfig{
			policy:        pol
			nan_policy:    .allow_nan
			max_rows:      4
			max_bytes:     16
			schema_limits: schema.SchemaLimits{ max_fields: 4, max_name_bytes: 16 }
		}) {
			bad.destroy()
			assert false
		} else {
			assert errors.code_of(err) == err_arrow_unsupported
			errors.destroy_error(err)
		}
		assert exp_pnull.is_valid()
	}

	// 5) Metadata huge n_pairs with tiny max_bytes fails closed without giant pre-allocation.
	mut huge_meta := [u8(0), 0, 0, 0]
	defer {
		unsafe { huge_meta.free() }
	}
	write_i32_native(unsafe { &u8(huge_meta.data) }, 0, i32(500_000))
	if _ := parse_arrow_field_id_metadata(unsafe { &char(huge_meta.data) }, 1_000_000, 32) {
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}
}
