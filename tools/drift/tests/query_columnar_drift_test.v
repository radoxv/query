module main

import base.errors
import base.resources
import codec.schema
import collections.hash
import drift_v
import math
import query.columnar
import x.json2

fn d_col_when_int_list(ctx &drift_v.DriftContext, case_id string, key string) ![]int {
	raw := ctx.when_any(case_id, key)!
	arr := raw.as_array()
	mut out := []int{cap: arr.len}
	for item in arr {
		out << item.int()
	}
	return out
}

fn d_col_make_id_temp_schema() !schema.Schema {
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
	return schema.new_schema('metrics', schema.SchemaVersion{ major: 1 }, fields, schema.SchemaLimits{
		max_fields:     8
		max_name_bytes: 32
	})
}

fn d_col_make_id_tag_schema() !schema.Schema {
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
	return schema.new_schema('tagged', schema.SchemaVersion{ major: 1 }, fields, schema.SchemaLimits{
		max_fields:     8
		max_name_bytes: 32
	})
}

fn d_col_make_single_i64_schema() !schema.Schema {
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
	return schema.new_schema('single_i64', schema.SchemaVersion{ major: 1 }, fields, schema.SchemaLimits{
		max_fields:     8
		max_name_bytes: 32
	})
}

fn d_col_csv_from_string_col(sc &columnar.StringColumn) !string {
	n := sc.len()
	mut parts := []string{cap: n}
	defer {
		unsafe { parts.free() }
	}
	for i := 0; i < n; i++ {
		ts, valid := sc.at(i)!
		if !valid || ts.len() == 0 {
			parts << ''
		} else {
			parts << ts.clone_string()!
		}
	}
	return parts.join(',')
}

fn d_col_csv_from_batch_tag(b &columnar.Batch) !string {
	sv := b.string_column('tag')!
	n := sv.len()
	mut parts := []string{cap: n}
	defer {
		unsafe { parts.free() }
	}
	for i := 0; i < n; i++ {
		ts, valid := sv.at(i)!
		if !valid || ts.len() == 0 {
			parts << ''
		} else {
			parts << ts.clone_string()!
		}
	}
	return parts.join(',')
}

fn run_query_columnar_case(mut ctx drift_v.DriftContext, case_id string) ! {
	op := ctx.when_str(case_id, 'operation')!
	mut ok := true
	mut err_code := ''
	mut category := ''
	mut int_out := i64(0)
	mut int_sec := i64(0)
	mut int_ter := i64(0)
	mut bool_out := false
	mut bool_sec := false
	mut text_out := ''
	mut items_out := []json2.Any{}

	match op {
		'batch_equal_length_slice_project' {
			samples := d_col_when_int_list(&ctx, case_id, 'samples')!
			defer {
				unsafe { samples.free() }
			}
			mut s := d_col_make_id_temp_schema()!
			defer {
				s.destroy()
			}
			mut bb := columnar.new_batch_builder(&s, columnar.BatchConfig{
				max_rows:   8
				nan_policy: .allow_nan
			})!
			defer {
				bb.destroy()
			}
			for i, v in samples {
				bb.append_i64(0, i64(v))!
				bb.append_f32(1, f32(i) + 1.5)!
			}
			mut batch := bb.finish()!
			int_out = i64(batch.row_count())

			if _ := batch.column[i32]('temp') {
			} else {
				int_ter = i64(errors.code_of(err))
				errors.destroy_error(err)
			}

			mut sliced := batch.slice(1, 2)!
			proj_names := ['temp', 'id']
			defer {
				unsafe { proj_names.free() }
			}
			mut projected := sliced.project(proj_names)!
			sliced.destroy()
			batch.destroy()

			f0 := projected.field_at(0)!
			f1 := projected.field_at(1)!
			text_out = '${f0.name}:${f0.id},${f1.name}:${f1.id}'

			id_view := projected.column[i64]('id')!
			bool_out = projected.is_valid() && projected.row_count() == 2
			items_out = []json2.Any{cap: id_view.len()}
			for i := 0; i < id_view.len(); i++ {
				v, valid := id_view.at(i)!
				if valid {
					items_out << json2.Any(v)
				}
			}
			projected.destroy()

			mut ragged := columnar.new_batch_builder(&s, columnar.BatchConfig{
				max_rows:   4
				nan_policy: .allow_nan
			})!
			defer {
				ragged.destroy()
			}
			ragged.append_i64(0, 1)!
			if mut rb := ragged.finish() {
				rb.destroy()
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
		}
		'column_null_zero_nan_bool_bytes' {
			mut fc := columnar.new_column[f64](columnar.ColumnConfig{
				max_rows:   4
				nan_policy: .allow_nan
				nullable:   true
			})!
			defer {
				fc.destroy()
			}
			fc.append(0.0)!
			fc.append(math.nan())!
			fc.append_null()!
			int_out = i64(fc.len())
			int_sec = i64(fc.null_count())
			n0 := fc.is_null(0)!
			n1 := fc.is_null(1)!
			n2 := fc.is_null(2)!
			v1 := fc.value(1) or { 0.0 }
			bool_out = !n0 && !n1 && n2 && math.is_nan(v1)

			mut rfc := columnar.new_column[f64](columnar.ColumnConfig{
				max_rows:   4
				nan_policy: .reject_nan
				nullable:   true
			})!
			defer {
				rfc.destroy()
			}
			if _ := rfc.append(math.nan()) {
			} else {
				int_ter = i64(errors.code_of(err))
				errors.destroy_error(err)
			}

			mut bc := columnar.new_bool_column(columnar.ColumnConfig{
				max_rows:   4
				nan_policy: .allow_nan
				nullable:   true
			})!
			defer {
				bc.destroy()
			}
			bc.append(false)!
			bc.append(true)!
			bc.append_null()!
			items_out = []json2.Any{cap: bc.len()}
			for i := 0; i < bc.len(); i++ {
				bv, valid := bc.at(i)!
				if !valid {
					items_out << json2.Any(i64(2))
				} else if bv {
					items_out << json2.Any(i64(1))
				} else {
					items_out << json2.Any(i64(0))
				}
			}

			mut byc := columnar.new_bytes_column(columnar.ColumnConfig{
				max_rows:       4
				max_data_bytes: 32
				nan_policy:     .allow_nan
				nullable:       true
			})!
			defer {
				byc.destroy()
			}
			payload := [u8(0xde), 0xad, 0xbe]
			defer {
				unsafe { payload.free() }
			}
			byc.append(payload)!
			bview := byc.as_view()!
			mv, mv_ok := bview.at(0)!
			bool_sec = mv_ok && mv.len() == 3 && mv.at(0)! == 0xde && mv.at(2)! == 0xbe
		}
		'string_null_empty_utf8' {
			text_arg := ctx.when_str(case_id, 'text_arg')!
			mut sc := columnar.new_string_column(columnar.ColumnConfig{
				max_rows:       8
				max_data_bytes: 64
				nan_policy:     .allow_nan
				nullable:       true
			})!
			defer {
				sc.destroy()
			}
			sc.append('')!
			sc.append_null()!
			sc.append(text_arg)!
			int_out = i64(sc.len())
			int_sec = i64(sc.null_count())
			n0 := sc.is_null(0)!
			n1 := sc.is_null(1)!
			ts0, ok0 := sc.at(0)!
			bool_out = !n0 && ok0 && ts0.len() == 0 && n1
			ts2, _ := sc.at(2)!
			text_out = ts2.clone_string()!

			bad_bytes := [u8(0xff), 0xfe]
			bad_str := bad_bytes.bytestr()
			defer {
				unsafe {
					bad_bytes.free()
					bad_str.free()
				}
			}
			if _ := sc.append(bad_str) {
			} else {
				int_ter = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			if sc.len() != 3 {
				bool_out = false
			}
		}
		'selection_compact_order' {
			samples := d_col_when_int_list(&ctx, case_id, 'samples')!
			defer {
				unsafe { samples.free() }
			}
			mut s := d_col_make_single_i64_schema()!
			defer {
				s.destroy()
			}
			mut bb := columnar.new_batch_builder(&s, columnar.BatchConfig{
				max_rows:   8
				nan_policy: .allow_nan
			})!
			defer {
				bb.destroy()
			}
			for i, v in samples {
				if i == 3 {
					bb.append_null(0)!
				} else {
					bb.append_i64(0, i64(v))!
				}
			}
			mut batch := bb.finish()!
			defer {
				batch.destroy()
			}

			sel_idx := [1, 3, 4]
			defer {
				unsafe { sel_idx.free() }
			}
			mut sel := columnar.new_selection(sel_idx, batch.row_count(), .preserve_order)!
			defer {
				sel.destroy()
			}
			mut compacted := sel.compact(&batch, .preserve_order)!
			defer {
				compacted.destroy()
			}
			col := compacted.column[i64]('id')!
			int_out = i64(compacted.row_count())
			int_sec = i64(col.null_count())
			bool_out = !col.is_null(0)! && col.is_null(1)! && !col.is_null(2)!
			items_out = []json2.Any{cap: compacted.row_count()}
			for i := 0; i < col.len(); i++ {
				v, valid := col.at(i)!
				if !valid {
					items_out << json2.Any(i64(-1))
				} else {
					items_out << json2.Any(v)
				}
			}

			bad_idx := [3, 1]
			defer {
				unsafe { bad_idx.free() }
			}
			if mut bad_sel := columnar.new_selection(bad_idx, batch.row_count(), .preserve_order) {
				bad_sel.destroy()
			} else {
				int_ter = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
		}
		'selection_bitset_intersect' {
			lim := int(ctx.when_int(case_id, 'int_limit')!)
			idx1 := [0, 2, 4]
			idx2 := [2, 3, 4]
			defer {
				unsafe {
					idx1.free()
					idx2.free()
				}
			}
			mut sel1 := columnar.new_selection(idx1, lim, .preserve_order)!
			defer {
				sel1.destroy()
			}
			mut bs := sel1.to_bitset()!
			defer {
				bs.destroy()
			}
			mut rt := columnar.selection_from_bitset(&bs)!
			defer {
				rt.destroy()
			}
			mut sel2 := columnar.new_selection(idx2, lim, .preserve_order)!
			defer {
				sel2.destroy()
			}
			mut inter := rt.intersect(&sel2)!
			defer {
				inter.destroy()
			}
			int_out = i64(inter.len())
			bool_out = inter.is_ordered()
			items_out = []json2.Any{cap: inter.len()}
			for i := 0; i < inter.len(); i++ {
				items_out << json2.Any(i64(inter.at(i)!))
			}
		}
		'dictionary_encode_decode' {
			mut sc := columnar.new_string_column(columnar.ColumnConfig{
				max_rows:       8
				max_data_bytes: 64
				nan_policy:     .allow_nan
				nullable:       true
			})!
			defer {
				sc.destroy()
			}
			sc.append('b')!
			sc.append_null()!
			sc.append('a')!
			sc.append('b')!
			sc.append('')!

			cfg := columnar.DictConfig{
				max_entries:    8
				max_rows:       8
				max_dict_bytes: 64
				seed:           hash.HashSeed{
					k0: 11
					k1: 22
				}
			}
			sv := sc.as_view()!
			mut dict := columnar.encode_string_column(sv, cfg)!
			defer {
				dict.destroy()
			}
			int_out = i64(dict.dict_len())
			int_sec = i64(dict.null_count())

			mut decoded := dict.decode()!
			defer {
				decoded.destroy()
			}
			text_out = d_col_csv_from_string_col(&decoded)!

			dict_vals := ['a', 'b']
			bad_codes := [i32(9)]
			defer {
				unsafe {
					dict_vals.free()
					bad_codes.free()
				}
			}
			if mut bad_dict := columnar.string_dict_from_parts(dict_vals, bad_codes, unsafe { nil },
				cfg)
			{
				bad_dict.destroy()
			} else {
				int_ter = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
		}
		'arrow_zero_copy_adopt_copy' {
			samples := d_col_when_int_list(&ctx, case_id, 'samples')!
			defer {
				unsafe { samples.free() }
			}
			mut s := d_col_make_id_tag_schema()!
			defer {
				s.destroy()
			}
			mut bb := columnar.new_batch_builder(&s, columnar.BatchConfig{
				max_rows:         8
				max_string_bytes: 64
				nan_policy:       .allow_nan
			})!
			defer {
				bb.destroy()
			}
			tags := ['a', '', 'b']
			defer {
				unsafe { tags.free() }
			}
			for i, v in samples {
				bb.append_i64(0, i64(v))!
				if i == 1 {
					bb.append_null(1)!
				} else {
					bb.append_string(1, tags[i])!
				}
			}
			mut batch := bb.finish()!
			col0_view := batch.column_at[i64](0)!
			col0_vals := col0_view.values_view()!
			col0_addr := col0_vals.address()!

			mut exp := columnar.export_arrow_batch(&batch)!
			exp_addr := exp.exported_data_address(0)!
			bool_out = exp_addr == col0_addr

			batch.destroy()

			icfg_adopt := columnar.ArrowImportConfig{
				policy:        .zero_copy_adopt
				nan_policy:    .allow_nan
				max_rows:      16
				max_bytes:     4096
				schema_limits: schema.SchemaLimits{
					max_fields:     8
					max_name_bytes: 32
				}
			}
			mut adopted := columnar.import_arrow_export(mut exp, icfg_adopt)!
			defer {
				adopted.destroy()
			}
			int_out = i64(adopted.row_count())
			adopted_id := adopted.column[i64]('id')!
			items_out = []json2.Any{cap: adopted_id.len()}
			for i := 0; i < adopted_id.len(); i++ {
				v, valid := adopted_id.at(i)!
				if valid {
					items_out << json2.Any(v)
				}
			}
			text_out = d_col_csv_from_batch_tag(&adopted)!

			mut exp2 := columnar.export_arrow_batch(&adopted)!
			icfg_copy := columnar.ArrowImportConfig{
				policy:        .copy
				nan_policy:    .allow_nan
				max_rows:      16
				max_bytes:     4096
				schema_limits: schema.SchemaLimits{
					max_fields:     8
					max_name_bytes: 32
				}
			}
			mut copied := columnar.import_arrow_export(mut exp2, icfg_copy)!
			defer {
				copied.destroy()
			}
			int_sec = i64(copied.row_count())
			exp2_released := exp2.is_released()
			exp2.release()
			exp2.release()
			bool_sec = exp2_released && exp2.is_released()
		}
		'arrow_invalid_abi' {
			icfg := columnar.ArrowImportConfig{
				policy:        .zero_copy_adopt
				nan_policy:    .allow_nan
				max_rows:      16
				max_bytes:     4096
				schema_limits: schema.SchemaLimits{
					max_fields:     8
					max_name_bytes: 32
				}
			}
			mut nil_s := unsafe { &C.ArrowSchema(nil) }
			mut nil_a := unsafe { &C.ArrowArray(nil) }
			if mut b := columnar.import_arrow_batch(mut nil_s, mut nil_a, icfg) {
				b.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}

			mut s := d_col_make_single_i64_schema()!
			defer {
				s.destroy()
			}
			mut bb := columnar.new_batch_builder(&s, columnar.BatchConfig{
				max_rows:   4
				nan_policy: .allow_nan
			})!
			defer {
				bb.destroy()
			}
			bb.append_i64(0, 1)!
			mut batch := bb.finish()!
			defer {
				batch.destroy()
			}
			mut exp := columnar.export_arrow_batch(&batch)!
			defer {
				exp.release()
			}
			mut rs := exp.raw_schema()!
			mut ra := exp.raw_array()!
			mut child0 := unsafe { rs.children[0] }
			orig_fmt := child0.format
			bad_fmt := 'tdD'
			child0.format = &char(bad_fmt.str)
			if mut b2 := columnar.import_arrow_batch(mut rs, mut ra, icfg) {
				b2.destroy()
			} else {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			child0.format = orig_fmt
			bool_out = exp.is_valid() && !exp.is_released()

			exp.release()
			if mut b3 := columnar.import_arrow_batch(mut rs, mut ra, icfg) {
				b3.destroy()
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
		}
		'batch_budget_single_lease' {
			lim := u64(ctx.when_int(case_id, 'int_limit')!)
			mut s := d_col_make_single_i64_schema()!
			defer {
				s.destroy()
			}
			mut tight := resources.new_budget(resources.BudgetOptions{
				limits:            resources.Limits{
					soft: resources.finite_limit(lim)
					hard: resources.finite_limit(lim)
				}
				max_active_leases: 8
			})!
			defer {
				tight.destroy()
			}
			if mut bb := columnar.new_batch_builder_with_budget(&s, columnar.BatchConfig{
				max_rows:   16
				nan_policy: .allow_nan
			}, mut tight)
			{
				bb.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			int_out = i64(tight.used())

			mut b2 := resources.new_budget(resources.BudgetOptions{
				limits:            resources.Limits{
					soft: resources.finite_limit(4096)
					hard: resources.finite_limit(4096)
				}
				max_active_leases: 8
			})!
			defer {
				b2.destroy()
			}
			mut bb2 := columnar.new_batch_builder_with_budget(&s, columnar.BatchConfig{
				max_rows:   8
				nan_policy: .allow_nan
			}, mut b2)!
			bb2.append_i64(0, 10)!
			bb2.append_i64(0, 20)!
			bb2.append_i64(0, 30)!
			mut batch := bb2.finish()!
			bb2.destroy()
			used_finish := b2.used()

			mut sl := batch.slice(1, 2)!
			used_slice := b2.used()

			proj_cols := ['id']
			defer {
				unsafe { proj_cols.free() }
			}
			mut pr := sl.project(proj_cols)!
			used_proj := b2.used()

			mut exp := columnar.export_arrow_batch(&pr)!
			used_exp := b2.used()

			batch.destroy()
			sl.destroy()
			pr.destroy()
			used_before_rel := b2.used()
			exp.release()
			int_sec = i64(b2.used())
			bool_out = used_finish > 0 && used_slice == used_finish && used_proj == used_finish
				&& used_exp == used_finish && used_before_rel == used_finish && int_sec == 0
		}
		'columnar_unset_zero' {
			mut s := d_col_make_single_i64_schema()!
			defer {
				s.destroy()
			}
			if mut bb := columnar.new_batch_builder(&s, columnar.BatchConfig{
				max_rows:   4
				nan_policy: .unset
			}) {
				bb.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			zero_b := columnar.Batch{}
			if _ := zero_b.column[i64]('x') {
			} else {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
		}
		'arrow_field_id_metadata' {
			samples := d_col_when_int_list(&ctx, case_id, 'samples')!
			defer {
				unsafe { samples.free() }
			}
			id0 := u32(samples[0])
			id1 := u32(samples[1])
			fields := [
				schema.FieldSpec{
					id:          id0
					name:        'alpha'
					kind:        .i64_t
					requirement: .required
				},
				schema.FieldSpec{
					id:          id1
					name:        'beta'
					kind:        .f64_t
					requirement: .optional
				},
			]
			defer {
				unsafe { fields.free() }
			}
			mut s := schema.new_schema('meta_ids', schema.SchemaVersion{ major: 1 }, fields,
				schema.SchemaLimits{ max_fields: 8, max_name_bytes: 32 })!
			defer {
				s.destroy()
			}
			mut bb := columnar.new_batch_builder(&s, columnar.BatchConfig{
				max_rows:   4
				nan_policy: .allow_nan
			})!
			defer {
				bb.destroy()
			}
			bb.append_i64(0, 100)!
			bb.append_f64(1, 1.5)!
			bb.append_i64(0, 200)!
			bb.append_null(1)!
			bb.append_i64(0, 300)!
			bb.append_f64(1, 3.5)!
			mut full := bb.finish()!
			defer {
				full.destroy()
			}
			mut sl := full.slice(1, 2)!
			defer {
				sl.destroy()
			}
			mut exp := columnar.export_arrow_batch(&sl)!
			defer {
				exp.release()
			}
			// Swap Arrow children so child 0 carries id1 (42) and child 1 carries id0 (10).
			mut rs := exp.raw_schema()!
			mut ra := exp.raw_array()!
			unsafe {
				c0s := rs.children[0]
				c1s := rs.children[1]
				rs.children[0] = c1s
				rs.children[1] = c0s
				c0a := ra.children[0]
				c1a := ra.children[1]
				ra.children[0] = c1a
				ra.children[1] = c0a
			}
			mut imp := columnar.import_arrow_export(mut exp, columnar.ArrowImportConfig{
				policy:          .zero_copy_adopt
				nan_policy:      .allow_nan
				max_rows:        16
				max_bytes:       1 << 16
				schema_limits:   schema.SchemaLimits{ max_fields: 8, max_name_bytes: 32 }
				field_id_policy: .preserve_required
			})!
			defer {
				imp.destroy()
			}
			f0 := imp.field_at(0)!
			f1 := imp.field_at(1)!
			int_out = i64(f0.id)
			int_sec = i64(f1.id)
			text_out = '${f0.name}:${f0.id},${f1.name}:${f1.id}'
			a0, oka0 := imp.column_at[i64](0)!.at(0)!
			_, okb0 := imp.column_at[f64](1)!.at(0)!
			b1, okb1 := imp.column_at[f64](1)!.at(1)!
			bool_out = oka0 && a0 == 200 && !okb0 && okb1 && b1 == 3.5

			// Strip metadata on child 0 -> .preserve_required fails closed with 72112 keeping export live.
			mut exp2 := columnar.export_arrow_batch(&sl)!
			defer {
				exp2.release()
			}
			mut rs2 := exp2.raw_schema()!
			unsafe {
				mut cs0 := rs2.children[0]
				if cs0.metadata != nil {
					free(voidptr(cs0.metadata))
					cs0.metadata = nil
				}
			}
			if mut bad := columnar.import_arrow_export(mut exp2, columnar.ArrowImportConfig{
				policy:          .copy
				nan_policy:      .allow_nan
				max_rows:        16
				max_bytes:       1 << 16
				schema_limits:   schema.SchemaLimits{ max_fields: 8, max_name_bytes: 32 }
				field_id_policy: .preserve_required
			}) {
				bad.destroy()
			} else {
				int_ter = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			bool_sec = exp2.is_valid()
		}
		'dictionary_coded_pred_remap' {
			mut sc := columnar.new_string_column(columnar.ColumnConfig{
				max_rows:       6
				max_data_bytes: 64
				nan_policy:     .allow_nan
				nullable:       true
			})!
			defer {
				sc.destroy()
			}
			sc.append('a')!
			sc.append_null()!
			sc.append('b')!
			sc.append('c')!
			sc.append('b')!
			sc.append('d')!
			dcfg := columnar.DictConfig{
				max_entries:    16
				max_rows:       16
				max_dict_bytes: 128
				seed:           hash.HashSeed{ k0: 7, k1: 11 }
			}
			mut d1 := columnar.encode_string_column(sc.as_view()!, dcfg)!
			defer {
				d1.destroy()
			}
			// filter_range ['b', 'c'] inclusive -> rows [2, 3, 4] (NULL row 1 excluded).
			mut sel_rng := d1.filter_range('b', 'c', true, true)!
			defer {
				sel_rng.destroy()
			}
			for i := 0; i < sel_rng.len(); i++ {
				items_out << json2.Any(i64(sel_rng.at(i)!))
			}
			// .ne 'b' excludes both 'b' rows AND NULL row 1 -> rows [0, 3, 5] (len 3).
			mut sel_ne := d1.filter_cmp(.ne, 'b')!
			defer {
				sel_ne.destroy()
			}
			mut comp := d1.compact_codes(&sel_rng)!
			defer {
				comp.destroy()
			}
			mut cdec := comp.decode()!
			defer {
				cdec.destroy()
			}
			// Merge d1 (6 rows) + second 1-row dictionary ['e'] -> 7 rows total.
			dv2 := ['e', 'b']
			c2 := [i32(0)]
			defer {
				unsafe {
					(&array(&dv2)).free()
					c2.free()
				}
			}
			mut d2 := columnar.string_dict_from_parts(dv2, c2, unsafe { nil }, dcfg)!
			defer {
				d2.destroy()
			}
			mut merged := columnar.merge_string_dictionaries(&d1, &d2, dcfg)!
			defer {
				merged.destroy()
			}
			int_out = i64(merged.len())
			mut mdec := merged.decode()!
			defer {
				mdec.destroy()
			}
			ts_last, ok_last := mdec.at(6)!
			bool_out = sel_ne.len() == 3 && cdec.len() == 3 && ok_last && ts_last.equals_str('e')

			// Negative checks: .unset op -> 72101; unmapped apply_remap -> 72111.
			if mut bad_op := d1.filter_cmp(.unset, 'a') {
				bad_op.destroy()
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			mut rmap := columnar.build_string_dict_remap(&d2, &d1, dcfg.seed)!
			defer {
				rmap.destroy()
			}
			_, mapped_e := rmap.map_code(0)!
			if mut bad_rm := d2.apply_remap(&d1, &rmap) {
				bad_rm.destroy()
			} else {
				int_ter = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			bool_sec = !mapped_e && merged.dict_len() == 5
		}
		else {
			return error('unsupported operation: ${op}')
		}
	}

	mut obs_map := map[string]json2.Any{}
	obs_map['ok'] = json2.Any(ok)
	obs_map['error_code'] = json2.Any(err_code)
	obs_map['category'] = json2.Any(category)
	obs_map['int_output'] = json2.Any(int_out)
	obs_map['int_secondary'] = json2.Any(int_sec)
	obs_map['int_tertiary'] = json2.Any(int_ter)
	obs_map['bool_output'] = json2.Any(bool_out)
	obs_map['bool_secondary'] = json2.Any(bool_sec)
	obs_map['text_output'] = json2.Any(text_out)
	obs_map['items'] = json2.Any(items_out)
	obs := json2.Any(obs_map).json_str()
	defer {
		unsafe {
			obs_map.free()
			if items_out.cap > 0 {
				items_out.free()
			}
			obs.free()
			if err_code != '' {
				err_code.free()
			}
			if text_out != '' {
				text_out.free()
			}
		}
	}
	ctx.check_projection(case_id, obs)!
	if !ctx.in_mutation {
		payload := json2.decode[json2.Any](obs)!
		ctx.record_observation_with_writes(case_id, payload, []string{})
	}
}

fn test_query_columnar_contract() ! {
	cases := [
		'batch-equal-length-typed-and-slice-survival',
		'column-null-zero-nan-bool-bytes',
		'string-column-null-vs-empty-and-utf8',
		'selection-compact-preserves-order',
		'selection-bitset-roundtrip-and-intersect',
		'dictionary-encode-decode-and-invalid-code',
		'arrow-zero-copy-export-adopt-and-copy',
		'arrow-invalid-abi-and-released-fails-closed',
		'batch-budget-rollback-and-single-lease-lifecycle',
		'columnar-unset-policy-and-zero-value-rejected',
		'arrow-field-id-metadata-preserve-swapped-and-stripped',
		'dictionary-coded-predicates-compact-and-remap',
	]
	defer {
		unsafe { cases.free() }
	}
	outcome := drift_v.run_drift_case(drift_v.RunOptions{
		contract: 'query-columnar'
		test:     'tools.drift.tests.query_columnar_drift_test#test_query_columnar_contract'
		cases:    cases
	}, fn (mut ctx drift_v.DriftContext) ! {
		for cid in ctx.cases {
			run_query_columnar_case(mut ctx, cid)!
		}
	})!
	assert outcome == 'passed'
}
