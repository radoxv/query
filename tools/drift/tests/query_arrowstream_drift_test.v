module main

import base.context as bctx
import base.errors
import codec.schema
import collections.hash
import drift_v
import query
import query.arrowstream
import query.columnar
import x.json2

fn d_as_make_schema() !schema.Schema {
	fields := [
		schema.FieldSpec{ id: 10, name: 'id', kind: .i64_t, requirement: .required },
		schema.FieldSpec{ id: 42, name: 'temp', kind: .f64_t, requirement: .optional },
	]
	defer {
		unsafe { fields.free() }
	}
	return schema.new_schema('d_as_tbl', schema.SchemaVersion{ major: 1 }, fields,
		schema.SchemaLimits{ max_fields: 8, max_name_bytes: 32 })
}

fn d_as_make_batch(s &schema.Schema, start_id int, nrows int) !columnar.Batch {
	mut bb := columnar.new_batch_builder(s, columnar.BatchConfig{
		max_rows:   if nrows > 0 { nrows } else { 1 }
		nan_policy: .allow_nan
	})!
	defer {
		bb.destroy()
	}
	for r in 0 .. nrows {
		id := i64(start_id + r)
		bb.append_i64(0, id)!
		if r % 3 == 0 {
			bb.append_null(1)!
		} else {
			bb.append_f64(1, f64(id) + 0.25)!
		}
	}
	return bb.finish()
}

struct DAsSrc {
mut:
	sch     schema.Schema
	total   int
	pulled  int
	closed  int
	fail_at int = -1
}

fn d_as_pull(mut ctx bctx.Context, user_data voidptr) !query.PullBatch {
	_ = ctx
	mut st := unsafe { &DAsSrc(user_data) }
	if st.fail_at >= 0 && st.pulled == st.fail_at {
		return errors.new_literal(query.err_io_failed, .unavailable, 'drift stream fail')
	}
	if st.pulled >= st.total {
		return query.PullBatch{
			has_batch: false
		}
	}
	b := d_as_make_batch(&st.sch, st.pulled * 4, 4)!
	st.pulled++
	return query.PullBatch{
		batch:     b
		has_batch: true
	}
}

fn d_as_close(user_data voidptr) {
	mut st := unsafe { &DAsSrc(user_data) }
	st.closed++
}

fn run_query_arrowstream_case(mut ctx drift_v.DriftContext, case_id string) ! {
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

	mut bg := bctx.background()
	defer {
		bg.destroy()
	}

	icfg := columnar.ArrowImportConfig{
		policy:          .zero_copy_adopt
		nan_policy:      .allow_nan
		max_rows:        1024
		max_bytes:       1 << 20
		schema_limits:   schema.SchemaLimits{ max_fields: 8, max_name_bytes: 32 }
		field_id_policy: .preserve_required
	}

	match op {
		'arrowstream_roundtrip_field_ids' {
			mut s := d_as_make_schema()!
			defer {
				s.destroy()
			}
			mut st := DAsSrc{
				sch:   d_as_make_schema()!
				total: 3
			}
			defer {
				st.sch.destroy()
			}
			src := query.new_source_ref(d_as_pull, d_as_close, voidptr(&st))!
			mut exp := arrowstream.export_source(&s, src)!
			mut rdr := arrowstream.import_arrow_stream_export(mut exp, icfg)!
			mut rsch := rdr.schema()!
			f0 := rsch.field_at(0)!
			f1 := rsch.field_at(1)!
			text_out = '${f0.name}:${f0.id},${f1.name}:${f1.id}'
			rsch.destroy()

			mut rows := 0
			for {
				mut pb := rdr.next(mut bg)!
				if !pb.has_batch {
					break
				}
				rows += pb.batch.row_count()
				pb.batch.destroy()
			}
			pb_eof := rdr.next(mut bg)!
			bool_out = !pb_eof.has_batch
			int_out = i64(rows)
			rdr.close()
			rdr.destroy()
			rdr.destroy()
			exp.release()
			exp.destroy()
			int_sec = i64(st.closed)
			bool_sec = rdr.is_closed() && exp.is_released()
		}
		'arrowstream_independent_lifetime' {
			lim := int(ctx.when_int(case_id, 'int_limit')!)
			mut s := d_as_make_schema()!
			defer {
				s.destroy()
			}
			mut b0 := d_as_make_batch(&s, 100, 4)!
			b_ptrs := [&b0]
			defer {
				unsafe { b_ptrs.free() }
			}
			mut exp := arrowstream.export_batches(&s, b_ptrs)!
			b0.destroy()
			mut rdr := arrowstream.import_arrow_stream_export(mut exp, icfg)!
			mut pb := rdr.next(mut bg)!
			// Destroy stream & reader BEFORE reading or destroying yielded batch!
			rdr.destroy()
			exp.destroy()
			int_out = i64(pb.batch.row_count())
			bool_out = pb.has_batch && pb.batch.is_valid()
			iv := pb.batch.column[i64]('id')!
			items_out = []json2.Any{cap: pb.batch.row_count()}
			for r in 0 .. pb.batch.row_count() {
				v, _ := iv.at(r)!
				items_out << json2.Any(v)
			}
			pb.batch.destroy()

			// into_source_ref lazy LIMIT early-stop closes source once.
			mut st := DAsSrc{
				sch:   d_as_make_schema()!
				total: 50
			}
			defer {
				st.sch.destroy()
			}
			src_in := query.new_source_ref(d_as_pull, d_as_close, voidptr(&st))!
			mut exp2 := arrowstream.export_source(&s, src_in)!
			defer {
				exp2.destroy()
			}
			mut rdr2 := arrowstream.import_arrow_stream_export(mut exp2, icfg)!
			defer {
				rdr2.destroy()
			}
			sref := rdr2.into_source_ref()!
			mut plan := query.scan_schema(&s, query.PlanConfig{
				max_nodes:      8
				max_expr_nodes: 8
				semantics:      query.PlanSemantics{
					nan_policy:      .ieee_754
					overflow_policy: .checked_error
				}
			})!
			defer {
				plan.destroy()
			}
			plan.limit(0, lim)!
			mut cur := plan.open_pull(mut bg, sref, query.ExecConfig{
				batch_size:          4
				memory_budget_bytes: 1 << 20
				spill_policy:        .forbid_spill
				hash_seed:           hash.HashSeed{ k0: 1, k1: 2 }
			})!
			defer {
				cur.destroy()
			}
			mut pbl := cur.next(mut bg)!
			got_lim := pbl.has_batch && pbl.batch.row_count() == lim
			pbl.batch.destroy()
			pbl_eof := cur.next(mut bg)!
			cur.destroy()
			int_sec = i64(st.pulled)
			int_ter = i64(st.closed)
			bool_sec = got_lim && !pbl_eof.has_batch
		}
		'arrowstream_abi_errors' {
			// 1) Nil stream -> 72203 (corrupt).
			mut nil_s := unsafe { &C.ArrowArrayStream(nil) }
			if mut r := arrowstream.import_arrow_stream(mut nil_s, icfg) {
				r.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			// 2) Released stream -> 72204.
			mut rel_s := C.ArrowArrayStream{}
			mut rel_ptr := &rel_s
			if mut r := arrowstream.import_arrow_stream(mut rel_ptr, icfg) {
				r.destroy()
			} else {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			// 3) Failing producer -> 72205 + close_fn called once.
			mut s := d_as_make_schema()!
			defer {
				s.destroy()
			}
			mut st := DAsSrc{
				sch:     d_as_make_schema()!
				total:   5
				fail_at: 0
			}
			defer {
				st.sch.destroy()
			}
			src := query.new_source_ref(d_as_pull, d_as_close, voidptr(&st))!
			mut exp := arrowstream.export_source(&s, src)!
			mut rdr := arrowstream.import_arrow_stream_export(mut exp, icfg)!
			if mut pb := rdr.next(mut bg) {
				pb.batch.destroy()
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			had_err_msg := rdr.last_error() != ''
			rdr.destroy()
			bool_out = st.closed == 1 && had_err_msg

			// 4) Zero-value reader -> 72202.
			mut zr := arrowstream.ArrowStreamReader{}
			if mut pb := zr.next(mut bg) {
				pb.batch.destroy()
			} else {
				int_ter = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			zr.destroy()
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

fn test_query_arrowstream_contract() ! {
	cases := [
		'arrowstream-export-import-roundtrip-and-field-ids',
		'arrowstream-independent-array-lifetime-and-into-source-ref',
		'arrowstream-abi-errors-and-released-fails-closed',
	]
	defer {
		unsafe { cases.free() }
	}
	outcome := drift_v.run_drift_case(drift_v.RunOptions{
		contract: 'query-arrowstream'
		test:     'tools.drift.tests.query_arrowstream_drift_test#test_query_arrowstream_contract'
		cases:    cases
	}, fn (mut ctx drift_v.DriftContext) ! {
		for cid in ctx.cases {
			run_query_arrowstream_case(mut ctx, cid)!
		}
	})!
	assert outcome == 'passed'
}
