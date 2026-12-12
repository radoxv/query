module main

import base.context as bctx
import base.errors
import codec.schema
import collections.hash
import flow
import query
import query.columnar

fn run() ! {
	fields := [
		schema.FieldSpec{
			id:          1
			name:        'sensor'
			kind:        .i64_t
			requirement: .required
		},
		schema.FieldSpec{
			id:          2
			name:        'temp'
			kind:        .f64_t
			requirement: .optional
		},
		schema.FieldSpec{
			id:          3
			name:        'tag'
			kind:        .string_t
			requirement: .optional
		},
	]
	defer {
		unsafe { fields.free() }
	}
	mut s := schema.new_schema('readings', schema.SchemaVersion{ major: 1 }, fields,
		schema.SchemaLimits{
			max_fields:     8
			max_name_bytes: 32
		})!
	defer {
		s.destroy()
	}
	mut bb := columnar.new_batch_builder(&s, columnar.BatchConfig{
		max_rows:         8
		max_string_bytes: 256
		nan_policy:       .allow_nan
	})!
	defer {
		bb.destroy()
	}
	bb.append_i64(0, 1)!
	bb.append_f64(1, 24.5)!
	bb.append_string(2, 'north')!
	bb.append_i64(0, 1)!
	bb.append_f64(1, 26.5)!
	bb.append_string(2, 'north')!
	bb.append_i64(0, 2)!
	bb.append_f64(1, 15.0)!
	bb.append_string(2, 'south')!

	mut batch := bb.finish()!
	defer {
		batch.destroy()
	}

	// Columnar Selection + Dictionary + Arrow zero-copy round-trip.
	sel_idx := [0, 1]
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
	mut dict := columnar.encode_string_column(compacted.string_column('tag')!, columnar.DictConfig{
		max_entries:    16
		max_rows:       16
		max_dict_bytes: 1024
		seed:           hash.HashSeed{
			k0: 1
			k1: 2
		}
	})!
	defer {
		dict.destroy()
	}
	mut exp := columnar.export_arrow_batch(&compacted)!
	defer {
		exp.release()
	}
	mut adopted := columnar.import_arrow_export(mut exp, columnar.ArrowImportConfig{
		policy:        .zero_copy_adopt
		nan_policy:    .allow_nan
		max_rows:      1024
		max_bytes:     1 << 20
		schema_limits: schema.SchemaLimits{
			max_fields:     8
			max_name_bytes: 32
		}
	})!
	defer {
		adopted.destroy()
	}

	// Logical Plan + Filter + GroupBy + Optimizer + collect.
	mut pred := query.gt('temp', query.scalar_f64(20.0))!
	defer {
		pred.destroy()
	}
	mut plan := query.scan_batch(&adopted, query.PlanConfig{
		max_nodes:      16
		max_expr_nodes: 32
		semantics:      query.PlanSemantics{
			nan_policy:      .ieee_754
			overflow_policy: .checked_error
		}
	})!
	defer {
		plan.destroy()
	}
	plan.filter(&pred)!
	group_keys := ['sensor']
	aggs := [
		query.AggSpec{
			kind:        .avg
			input_col:   'temp'
			output_name: 'avg_temp'
		},
	]
	defer {
		unsafe {
			(&array(&group_keys)).free()
			aggs.free()
		}
	}
	plan.group_by(group_keys, aggs)!
	mut opt := query.optimize(&plan, query.OptimizerConfig{
		mode:                .enabled
		predicate_pushdown:  true
		projection_pushdown: true
		filter_fusion:       true
		constant_folding:    true
	})!
	defer {
		opt.destroy()
	}

	mut ctx := bctx.background()
	defer {
		ctx.destroy()
	}
	exec_cfg := query.ExecConfig{
		batch_size:          4
		memory_budget_bytes: 1 << 20
		spill_policy:        .forbid_spill
		hash_seed:           hash.HashSeed{
			k0: 1
			k1: 2
		}
	}
	mut res := opt.collect(mut ctx, exec_cfg)!
	defer {
		res.destroy()
	}
	assert res.row_count() == 1

	// Stream via flow.Channel[columnar.Batch].
	mut ch := flow.new_channel[columnar.Batch](flow.ChannelConfig{
		capacity:     4
		backpressure: .fail_fast
	})!
	defer {
		_ = query.drain_and_destroy_channel(mut ch)
	}
	st := query.execute_to_channel(mut ctx, &opt, exec_cfg, mut ch, .close_on_finish)!
	assert st.rows_out == 1
	out_s := res.row_count().str()
	println(out_s)
	unsafe { out_s.free() }
}

fn main() {
	run() or {
		errors.destroy_error(err)
		exit(1)
	}
}
