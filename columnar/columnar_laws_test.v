module columnar

import base.errors
import codec.schema
import collections.hash
import math

struct SplitMix64 {
mut:
	state u64
}

fn (mut r SplitMix64) next_u64() u64 {
	r.state += u64(0x9e3779b97f4a7c15)
	mut z := r.state
	z = (z ^ (z >> 30)) * u64(0xbf58476d1ce4e5b9)
	z = (z ^ (z >> 27)) * u64(0x94d049bb133111eb)
	return z ^ (z >> 31)
}

fn (mut r SplitMix64) next_int(bound int) int {
	return int(r.next_u64() % u64(bound))
}

@[inline]
fn f64_bits(v f64) u64 {
	mut bits := u64(0)
	unsafe {
		vmemcpy(&bits, &v, 8)
	}
	return bits
}

fn make_laws_schema() !schema.Schema {
	fields := [
		schema.FieldSpec{
			id:          1
			name:        'k'
			kind:        .i64_t
			requirement: .optional
		},
		schema.FieldSpec{
			id:          2
			name:        'f'
			kind:        .f64_t
			requirement: .optional
		},
		schema.FieldSpec{
			id:          3
			name:        's'
			kind:        .string_t
			requirement: .optional
		},
		schema.FieldSpec{
			id:          4
			name:        'b'
			kind:        .bool_t
			requirement: .optional
		},
	]
	defer {
		unsafe { fields.free() }
	}
	return schema.new_schema('laws', schema.SchemaVersion{ major: 1 }, fields, schema.SchemaLimits{
		max_fields:     8
		max_name_bytes: 32
	})
}

// Law 1 & 2 & 3: Equal-length batch invariant, NULL != 0 != NaN, NULL != ""
fn test_law_equal_length_null_nan_and_empty_string() {
	mut rng := SplitMix64{
		state: u64(0xdeadbeefcafe1234)
	}
	mut sch := make_laws_schema() or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		sch.destroy()
	}

	n := 24
	mut ref_k := []i64{len: n, cap: n}
	mut ref_k_valid := []bool{len: n, cap: n}
	mut ref_f_bits := []u64{len: n, cap: n}
	mut ref_f_valid := []bool{len: n, cap: n}
	mut ref_s := []string{len: n, cap: n}
	mut ref_s_valid := []bool{len: n, cap: n}
	mut ref_b := []bool{len: n, cap: n}
	mut ref_b_valid := []bool{len: n, cap: n}
	defer {
		unsafe {
			ref_k.free()
			ref_k_valid.free()
			ref_f_bits.free()
			ref_f_valid.free()
			(&array(&ref_s)).free()
			ref_s_valid.free()
			ref_b.free()
			ref_b_valid.free()
		}
	}

	mut bb := new_batch_builder(&sch, BatchConfig{
		max_rows:         n
		max_string_bytes: 512
		nan_policy:       .allow_nan
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		bb.destroy()
	}

	str_pool := ['', 'a', 'hello', 'world', '']
	defer {
		unsafe { (&array(&str_pool)).free() }
	}

	for i := 0; i < n; i++ {
		if rng.next_int(4) == 0 {
			bb.append_null(0) or {
				errors.destroy_error(err)
				assert false
			}
			ref_k_valid[i] = false
		} else {
			v := i64(rng.next_int(1000) - 500)
			bb.append_i64(0, v) or {
				errors.destroy_error(err)
				assert false
			}
			ref_k[i] = v
			ref_k_valid[i] = true
		}

		f_kind := rng.next_int(4)
		if f_kind == 0 {
			bb.append_null(1) or {
				errors.destroy_error(err)
				assert false
			}
			ref_f_valid[i] = false
		} else if f_kind == 1 {
			bb.append_f64(1, 0.0) or {
				errors.destroy_error(err)
				assert false
			}
			ref_f_bits[i] = f64_bits(0.0)
			ref_f_valid[i] = true
		} else if f_kind == 2 {
			nv := math.nan()
			bb.append_f64(1, nv) or {
				errors.destroy_error(err)
				assert false
			}
			ref_f_bits[i] = f64_bits(nv)
			ref_f_valid[i] = true
		} else {
			fv := f64(rng.next_int(200)) * 0.25
			bb.append_f64(1, fv) or {
				errors.destroy_error(err)
				assert false
			}
			ref_f_bits[i] = f64_bits(fv)
			ref_f_valid[i] = true
		}

		if rng.next_int(4) == 0 {
			bb.append_null(2) or {
				errors.destroy_error(err)
				assert false
			}
			ref_s_valid[i] = false
		} else {
			sv := str_pool[rng.next_int(str_pool.len)]
			bb.append_string(2, sv) or {
				errors.destroy_error(err)
				assert false
			}
			ref_s[i] = sv
			ref_s_valid[i] = true
		}

		if rng.next_int(4) == 0 {
			bb.append_null(3) or {
				errors.destroy_error(err)
				assert false
			}
			ref_b_valid[i] = false
		} else {
			bv := (rng.next_int(2) == 1)
			bb.append_bool(3, bv) or {
				errors.destroy_error(err)
				assert false
			}
			ref_b[i] = bv
			ref_b_valid[i] = true
		}
	}

	mut batch := bb.finish() or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		batch.destroy()
	}

	assert batch.row_count() == n
	kc := batch.column_at[i64](0) or {
		errors.destroy_error(err)
		assert false
		return
	}
	fc := batch.column_at[f64](1) or {
		errors.destroy_error(err)
		assert false
		return
	}
	sc := batch.string_column_at(2) or {
		errors.destroy_error(err)
		assert false
		return
	}
	bc := batch.bool_column_at(3) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert kc.len() == n && fc.len() == n && sc.len() == n && bc.len() == n

	for i := 0; i < n; i++ {
		kv, kok := kc.at(i) or {
			errors.destroy_error(err)
			assert false
			return
		}
		assert kok == ref_k_valid[i]
		if kok {
			assert kv == ref_k[i]
		}

		fv, fok := fc.at(i) or {
			errors.destroy_error(err)
			assert false
			return
		}
		assert fok == ref_f_valid[i]
		if fok {
			assert f64_bits(fv) == ref_f_bits[i]
		}

		sv, sok := sc.at(i) or {
			errors.destroy_error(err)
			assert false
			return
		}
		assert sok == ref_s_valid[i]
		if sok {
			assert sv.equals_str(ref_s[i])
		}

		bv, bok := bc.at(i) or {
			errors.destroy_error(err)
			assert false
			return
		}
		assert bok == ref_b_valid[i]
		if bok {
			assert bv == ref_b[i]
		}
	}

	// Law 4: Selection compaction & order preservation + bitset round-trip
	sel_indices := [1, 3, 7, 12, 19, 23]
	defer {
		unsafe { sel_indices.free() }
	}
	mut sel := new_selection(sel_indices, n, .preserve_order) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		sel.destroy()
	}
	mut bs := sel.to_bitset() or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		bs.destroy()
	}
	mut sel_rt := selection_from_bitset(&bs) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		sel_rt.destroy()
	}
	assert sel_rt.len() == sel.len()
	for pos := 0; pos < sel.len(); pos++ {
		assert (sel_rt.at(pos) or { -1 }) == sel_indices[pos]
	}

	mut comp := sel.compact(&batch, .preserve_order) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		comp.destroy()
	}
	assert comp.row_count() == sel_indices.len
	ck := comp.column_at[i64](0) or {
		errors.destroy_error(err)
		assert false
		return
	}
	cf := comp.column_at[f64](1) or {
		errors.destroy_error(err)
		assert false
		return
	}
	cs := comp.string_column_at(2) or {
		errors.destroy_error(err)
		assert false
		return
	}
	cb := comp.bool_column_at(3) or {
		errors.destroy_error(err)
		assert false
		return
	}
	for pos, src_row in sel_indices {
		kv, kok := ck.at(pos) or {
			errors.destroy_error(err)
			assert false
			return
		}
		assert kok == ref_k_valid[src_row]
		if kok {
			assert kv == ref_k[src_row]
		}
		fv, fok := cf.at(pos) or {
			errors.destroy_error(err)
			assert false
			return
		}
		assert fok == ref_f_valid[src_row]
		if fok {
			assert f64_bits(fv) == ref_f_bits[src_row]
		}
		sv, sok := cs.at(pos) or {
			errors.destroy_error(err)
			assert false
			return
		}
		assert sok == ref_s_valid[src_row]
		if sok {
			assert sv.equals_str(ref_s[src_row])
		}
		bv, bok := cb.at(pos) or {
			errors.destroy_error(err)
			assert false
			return
		}
		assert bok == ref_b_valid[src_row]
		if bok {
			assert bv == ref_b[src_row]
		}
	}

	// Law 6: Arrow C Data Interface zero-copy & round-trip (adopt + copy)
	mut exp := export_arrow_batch(&comp) or {
		errors.destroy_error(err)
		assert false
		return
	}
	icfg := ArrowImportConfig{
		policy:        .zero_copy_adopt
		nan_policy:    .allow_nan
		max_rows:      64
		max_bytes:     4096
		schema_limits: schema.SchemaLimits{
			max_fields:     8
			max_name_bytes: 32
		}
	}
	mut imp := import_arrow_export(mut exp, icfg) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		imp.destroy()
	}
	assert imp.row_count() == comp.row_count()
	ik := imp.column_at[i64](0) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert ik.len() == sel_indices.len
	for pos, src_row in sel_indices {
		kv, kok := ik.at(pos) or {
			errors.destroy_error(err)
			assert false
			return
		}
		assert kok == ref_k_valid[src_row]
		if kok {
			assert kv == ref_k[src_row]
		}
	}
}

// Law 5 & 7: Dictionary encode/decode round-trip + error atomicity
fn test_law_dictionary_roundtrip_and_error_atomicity() {
	mut rng := SplitMix64{
		state: u64(0x123456789abcdef0)
	}
	pool := ['', 'alpha', 'beta', 'gamma', 'delta']
	defer {
		unsafe { (&array(&pool)).free() }
	}
	n := 20
	mut ref_s := []string{len: n, cap: n}
	mut ref_valid := []bool{len: n, cap: n}
	defer {
		unsafe {
			(&array(&ref_s)).free()
			ref_valid.free()
		}
	}
	mut sc := new_string_column(ColumnConfig{
		max_rows:       n
		max_data_bytes: 256
		nan_policy:     .allow_nan
		nullable:       true
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		sc.destroy()
	}
	for i := 0; i < n; i++ {
		if rng.next_int(4) == 0 {
			sc.append_null() or {
				errors.destroy_error(err)
				assert false
			}
			ref_valid[i] = false
		} else {
			sv := pool[rng.next_int(pool.len)]
			sc.append(sv) or {
				errors.destroy_error(err)
				assert false
			}
			ref_s[i] = sv
			ref_valid[i] = true
		}
	}
	sv := sc.as_view() or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut sd := encode_string_column(sv, DictConfig{
		max_entries:    16
		max_rows:       n
		max_dict_bytes: 256
		seed:           hash.HashSeed{
			k0: 42
			k1: 99
		}
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		sd.destroy()
	}
	for i := 0; i < n; i++ {
		code, ok := sd.code_at(i) or {
			errors.destroy_error(err)
			assert false
			return
		}
		assert ok == ref_valid[i]
		if ok {
			assert code >= 0 && int(code) < sd.dict_len()
		}
	}
	mut dec := sd.decode() or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		dec.destroy()
	}
	assert dec.len() == n
	for i := 0; i < n; i++ {
		ts, ok := dec.at(i) or {
			errors.destroy_error(err)
			assert false
			return
		}
		assert ok == ref_valid[i]
		if ok {
			assert ts.equals_str(ref_s[i])
		}
	}

	// Error atomicity: appending past capacity leaves len() and null_count() unchanged
	prev_len := sc.len()
	prev_nulls := sc.null_count()
	if _ := sc.append('overflow') {
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}
	assert sc.len() == prev_len && sc.null_count() == prev_nulls
}
