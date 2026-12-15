module query

import base.errors
import codec.schema

// OptimizerConfig controls separated logical optimization passes.
// Numeric NaN and overflow semantics are inherited directly from Plan.semantics().
pub struct OptimizerConfig {
pub:
	mode                OptimizerMode
	predicate_pushdown  bool
	projection_pushdown bool
	filter_fusion       bool
	constant_folding    bool
	topn_pushdown       bool
}

// validate rejects OptimizerMode.unset.
pub fn (c OptimizerConfig) validate() ! {
	if c.mode == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'optimizer mode must not be unset')
	}
}

// OptimizerReport records deterministic rewrite counts applied by optimize_with_report:
// - predicates_pushed: number of single-operator pushdown hops performed
// - projections_pruned: number of unused scan columns eliminated
// - filters_fused: number of adjacent Filter nodes merged into one short-circuit Filter
// - constants_folded: number of pure non-throwing constant sub-expressions folded
// - topn_fused: number of Limit-over-Sort pairs enabled for bounded stable Top-N execution
pub struct OptimizerReport {
pub:
	predicates_pushed  int
	projections_pruned int
	filters_fused      int
	constants_folded   int
	topn_fused         int
}

fn str_in_slice(s string, arr []string) bool {
	for i in 0 .. arr.len {
		if arr[i] == s {
			return true
		}
	}
	return false
}

fn append_unique_str(mut dst []string, s string) {
	if s == '' || str_in_slice(s, dst) {
		return
	}
	if dst.len < dst.cap {
		dst << s.clone()
	}
}

fn strip_col_prefix(name string, prefix string) (string, bool) {
	if prefix == '' {
		return name, true
	}
	if name.len > prefix.len && name.starts_with(prefix) {
		return name[prefix.len..], true
	}
	return '', false
}

fn rewrite_expr_strip_prefix(e &Expr, prefix string) !Expr {
	if prefix == '' {
		return e.clone()
	}
	mut cloned := e.clone()!
	for i in 0 .. cloned.nodes.len {
		if cloned.nodes[i].op == .op_col {
			sidx := cloned.nodes[i].str_idx
			old_s := cloned.strings[sidx]
			stripped, ok := strip_col_prefix(old_s, prefix)
			if ok {
				new_s := clone_owned_str(stripped)
				if prefix != '' && stripped != '' {
					unsafe { stripped.free() }
				}
				if old_s.len > 0 {
					unsafe { old_s.free() }
				}
				cloned.strings[sidx] = new_s
			}
		}
	}
	return cloned
}

fn mark_reachable_nodes(nodes []PlanNode, idx int, mut vis []bool) {
	if idx < 0 || idx >= nodes.len || vis[idx] {
		return
	}
	vis[idx] = true
	if nodes[idx].left >= 0 {
		mark_reachable_nodes(nodes, nodes[idx].left, mut vis)
	}
	if nodes[idx].right >= 0 {
		mark_reachable_nodes(nodes, nodes[idx].right, mut vis)
	}
}

fn compact_plan_nodes(mut opt Plan) {
	n := opt.nodes.len
	if n == 0 || opt.root_idx < 0 || opt.root_idx >= n {
		return
	}
	mut vis := []bool{len: n, init: false}
	defer {
		unsafe { vis.free() }
	}
	mark_reachable_nodes(opt.nodes, opt.root_idx, mut vis)

	mut remap := []int{len: n, init: -1}
	defer {
		unsafe { remap.free() }
	}
	mut live_count := 0
	for i in 0 .. n {
		if vis[i] {
			remap[i] = live_count
			live_count++
		}
	}
	if live_count == n {
		opt.nodes_count = n
		return
	}
	new_cap := if opt.cfg.max_nodes > live_count { opt.cfg.max_nodes } else { live_count }
	mut new_nodes := []PlanNode{cap: new_cap}
	for i in 0 .. n {
		if !vis[i] {
			destroy_plan_node(mut opt.nodes[i])
			continue
		}
		mut node := opt.nodes[i]
		if node.left >= 0 {
			node.left = remap[node.left]
		}
		if node.right >= 0 {
			node.right = remap[node.right]
		}
		new_nodes << node
	}
	unsafe { opt.nodes.free() }
	opt.nodes = new_nodes
	opt.root_idx = remap[opt.root_idx]
	opt.nodes_count = opt.nodes.len
}

fn replace_node_refs(mut opt Plan, old_idx int, new_idx int) {
	if opt.root_idx == old_idx {
		opt.root_idx = new_idx
	}
	for i in 0 .. opt.nodes.len {
		if opt.nodes[i].left == old_idx {
			opt.nodes[i].left = new_idx
		}
		if opt.nodes[i].right == old_idx {
			opt.nodes[i].right = new_idx
		}
	}
}

fn run_constant_folding(mut opt Plan) !int {
	mut total := 0
	for i in 0 .. opt.nodes.len {
		if opt.nodes[i].kind == .node_filter {
			for pi in 0 .. opt.nodes[i].preds.len {
				folded, cnt := expr_fold_constants(&opt.nodes[i].preds[pi], opt.cfg.semantics)!
				if cnt > 0 {
					opt.nodes[i].preds[pi].destroy()
					opt.nodes[i].preds[pi] = folded
					total += cnt
				} else {
					mut f_mut := folded
					f_mut.destroy()
				}
			}
		} else if opt.nodes[i].kind == .node_project_exprs {
			for ei in 0 .. opt.nodes[i].proj_exprs.len {
				folded, cnt := expr_fold_constants(&opt.nodes[i].proj_exprs[ei], opt.cfg.semantics)!
				if cnt > 0 {
					opt.nodes[i].proj_exprs[ei].destroy()
					opt.nodes[i].proj_exprs[ei] = folded
					total += cnt
				} else {
					mut f_mut := folded
					f_mut.destroy()
				}
			}
		}
	}
	return total
}

fn can_push_across_project_exprs(c &PlanNode, pred &Expr, sem PlanSemantics) bool {
	for i in 0 .. c.proj_exprs.len {
		if expr_is_fallible(&c.proj_exprs[i], sem) {
			return false
		}
	}
	mut pcols := expr_collect_cols(pred)
	defer {
		free_string_slice(mut pcols)
	}
	for i in 0 .. pcols.len {
		col := pcols[i]
		mut is_passthrough := false
		for j in 0 .. c.proj_names.len {
			if c.proj_names[j] == col {
				e := &c.proj_exprs[j]
				rn := e.nodes[e.root]
				if rn.op == .op_col && e.strings[rn.str_idx] == col {
					is_passthrough = true
				}
				break
			}
		}
		if !is_passthrough {
			return false
		}
	}
	return true
}

enum PushTarget {
	none
	left
	right
}

fn classify_join_push(nodes []PlanNode, c &PlanNode, pred &Expr) (PushTarget, string) {
	if c.join_cfg.kind == .full_outer {
		return .none, ''
	}
	mut pcols := expr_collect_cols(pred)
	defer {
		free_string_slice(mut pcols)
	}
	if pcols.len == 0 {
		return .none, ''
	}
	ls := &nodes[c.left].out_schema
	rs := &nodes[c.right].out_schema
	mut all_left := true
	mut all_right := true
	for i in 0 .. pcols.len {
		col := pcols[i]
		l_name, l_ok := strip_col_prefix(col, c.join_cfg.left_prefix)
		in_l := l_ok && ls.field(l_name) != none
		if l_ok && c.join_cfg.left_prefix.len > 0 && l_name.len > 0 {
			unsafe { l_name.free() }
		}
		r_name, r_ok := strip_col_prefix(col, c.join_cfg.right_prefix)
		in_r := r_ok && rs.field(r_name) != none
		if r_ok && c.join_cfg.right_prefix.len > 0 && r_name.len > 0 {
			unsafe { r_name.free() }
		}
		if !in_l || in_r {
			all_left = false
		}
		if !in_r || in_l {
			all_right = false
		}
	}
	if all_left && c.join_cfg.kind in [.inner, .left_outer, .left_semi, .left_anti] {
		return .left, c.join_cfg.left_prefix
	}
	if all_right && c.join_cfg.kind in [.inner, .right_outer] {
		return .right, c.join_cfg.right_prefix
	}
	return .none, ''
}

fn push_pred_to_target(mut opt Plan, target_child_idx int, pred &Expr, strip_prefix string) ! {
	mut cloned_pred := rewrite_expr_strip_prefix(pred, strip_prefix)!
	mut ok := false
	defer {
		if !ok {
			cloned_pred.destroy()
		}
	}
	mut out_s := clone_schema_exact(&opt.nodes[target_child_idx].out_schema)!
	mut preds := []Expr{cap: 1}
	preds << cloned_pred
	if opt.nodes.len >= opt.nodes.cap {
		// Grow nodes capacity safely when optimizer inserts pushed Filter nodes.
		new_cap := opt.nodes.cap * 2 + 8
		mut grown := []PlanNode{cap: new_cap}
		for i in 0 .. opt.nodes.len {
			grown << opt.nodes[i]
		}
		unsafe { opt.nodes.free() }
		opt.nodes = grown
	}
	new_f_idx := opt.nodes.len
	opt.nodes << PlanNode{
		kind:       .node_filter
		left:       target_child_idx
		out_schema: out_s
		preds:      preds
	}
	ok = true
	replace_node_refs(mut opt, target_child_idx, new_f_idx)
	// Restore the new filter's own child link (replace_node_refs does not touch new_f_idx's left because new_f_idx.left == target_child_idx would have been overwritten!).
	opt.nodes[new_f_idx].left = target_child_idx
}

fn agg_node_is_fallible(aggs []AggSpec, in_schema &schema.Schema, sem PlanSemantics) bool {
	for i in 0 .. aggs.len {
		if aggs[i].kind == .sum {
			return true
		}
		if sem.nan_policy == .reject_nan && aggs[i].kind != .count_all {
			fv := in_schema.field(aggs[i].input_col) or { continue }
			if fv.kind in [.f32_t, .f64_t] {
				return true
			}
		}
	}
	return false
}

fn run_predicate_pushdown(mut opt Plan) !int {
	mut pushed := 0
	mut changed := true
	for changed {
		changed = false
		n := opt.nodes.len
		mut vis := []bool{len: n, init: false}
		defer {
			unsafe { vis.free() }
		}
		mark_reachable_nodes(opt.nodes, opt.root_idx, mut vis)
		for f_idx := 0; f_idx < n; f_idx++ {
			if !vis[f_idx] || opt.nodes[f_idx].kind != .node_filter {
				continue
			}
			c_idx := opt.nodes[f_idx].left
			if c_idx < 0 {
				continue
			}
			ckind := opt.nodes[c_idx].kind
			if ckind in [.node_scan_batch, .node_scan_source, .node_limit, .node_filter] {
				continue
			}
			mut remaining := []Expr{cap: opt.nodes[f_idx].preds.len}
			mut rem_ok := false
			defer {
				if !rem_ok && remaining.cap > 0 {
					unsafe { remaining.free() }
				}
			}
			mut pushed_any := false
			for pi in 0 .. opt.nodes[f_idx].preds.len {
				pred := &opt.nodes[f_idx].preds[pi]
				fallible := expr_is_fallible(pred, opt.cfg.semantics)
				mut can_push := false
				mut target_idx := -1
				mut prefix_to_strip := ''
				match ckind {
					.node_project {
						can_push = true
						target_idx = opt.nodes[c_idx].left
					}
					.node_project_exprs {
						if can_push_across_project_exprs(&opt.nodes[c_idx], pred, opt.cfg.semantics) {
							can_push = true
							target_idx = opt.nodes[c_idx].left
						}
					}
					.node_sort {
						if opt.cfg.semantics.nan_policy != .reject_nan {
							can_push = true
							target_idx = opt.nodes[c_idx].left
						}
					}
					.node_aggregate {
						agg_in_idx := opt.nodes[c_idx].left
						agg_fallible := agg_in_idx < 0
							|| agg_node_is_fallible(opt.nodes[c_idx].agg_specs, &opt.nodes[agg_in_idx].out_schema,
								opt.cfg.semantics)
						if !fallible && !agg_fallible {
							mut pcols := expr_collect_cols(pred)
							mut all_keys := pcols.len > 0
							for ki in 0 .. pcols.len {
								if !str_in_slice(pcols[ki], opt.nodes[c_idx].agg_keys) {
									all_keys = false
									break
								}
							}
							free_string_slice(mut pcols)
							if all_keys {
								can_push = true
								target_idx = opt.nodes[c_idx].left
							}
						}
					}
					.node_join {
						if !fallible {
							pt, pfx := classify_join_push(opt.nodes, &opt.nodes[c_idx], pred)
							if pt == .left {
								can_push = true
								target_idx = opt.nodes[c_idx].left
								prefix_to_strip = pfx
							} else if pt == .right {
								can_push = true
								target_idx = opt.nodes[c_idx].right
								prefix_to_strip = pfx
							}
						}
					}
					else {}
				}
				if can_push && target_idx >= 0 {
					push_pred_to_target(mut opt, target_idx, pred, prefix_to_strip)!
					mut p_mut := opt.nodes[f_idx].preds[pi]
					p_mut.destroy()
					opt.nodes[f_idx].preds[pi] = Expr{}
					pushed++
					pushed_any = true
					changed = true
				} else {
					remaining << opt.nodes[f_idx].preds[pi]
				}
			}
			if pushed_any {
				unsafe { opt.nodes[f_idx].preds.free() }
				opt.nodes[f_idx].preds = remaining
				rem_ok = true
				if remaining.len == 0 {
					replace_node_refs(mut opt, f_idx, c_idx)
				}
				break
			} else {
				rem_ok = true
				unsafe { remaining.free() }
			}
		}
	}
	return pushed
}

fn run_filter_fusion(mut opt Plan) int {
	mut fused := 0
	mut changed := true
	for changed {
		changed = false
		n := opt.nodes.len
		mut vis := []bool{len: n, init: false}
		mark_reachable_nodes(opt.nodes, opt.root_idx, mut vis)
		for f_idx := 0; f_idx < n; f_idx++ {
			if !vis[f_idx] || opt.nodes[f_idx].kind != .node_filter {
				continue
			}
			c_idx := opt.nodes[f_idx].left
			if c_idx < 0 || opt.nodes[c_idx].kind != .node_filter {
				continue
			}
			total_preds := opt.nodes[c_idx].preds.len + opt.nodes[f_idx].preds.len
			mut merged := []Expr{cap: total_preds}
			for i in 0 .. opt.nodes[c_idx].preds.len {
				merged << opt.nodes[c_idx].preds[i]
			}
			for i in 0 .. opt.nodes[f_idx].preds.len {
				merged << opt.nodes[f_idx].preds[i]
			}
			unsafe {
				opt.nodes[c_idx].preds.free()
				opt.nodes[f_idx].preds.free()
			}
			opt.nodes[c_idx].preds = []Expr{}
			opt.nodes[f_idx].preds = merged
			opt.nodes[f_idx].left = opt.nodes[c_idx].left
			fused++
			changed = true
			break
		}
		unsafe { vis.free() }
	}
	return fused
}

fn run_projection_pushdown_node(mut opt Plan, idx int, needed []string, mut pruned &int) {
	if idx < 0 || idx >= opt.nodes.len {
		return
	}
	kind := opt.nodes[idx].kind
	match kind {
		.node_scan_batch, .node_scan_source {
			fc := opt.nodes[idx].out_schema.field_count()
			prev_cols := if opt.nodes[idx].needed_cols.len > 0 {
				opt.nodes[idx].needed_cols.len
			} else if opt.nodes[idx].preserve_cardinality {
				0
			} else {
				fc
			}
			mut kept := []string{cap: fc}
			for i := 0; i < fc; i++ {
				fv := opt.nodes[idx].out_schema.field_at(i) or { continue }
				if str_in_slice(fv.name, needed) {
					kept << clone_owned_str(fv.name)
				}
			}
			pruned_here := if prev_cols > kept.len { prev_cols - kept.len } else { 0 }
			unsafe {
				*pruned = *pruned + pruned_here
			}
			was_narrowed := opt.nodes[idx].needed_cols.len > 0
				|| opt.nodes[idx].preserve_cardinality
			free_string_slice(mut opt.nodes[idx].needed_cols)
			if kept.len == fc && !was_narrowed {
				free_string_slice(mut kept)
				opt.nodes[idx].needed_cols = []string{}
				opt.nodes[idx].preserve_cardinality = false
			} else {
				opt.nodes[idx].needed_cols = kept
				opt.nodes[idx].preserve_cardinality = kept.len == 0
			}
		}
		.node_project {
			c_idx := opt.nodes[idx].left
			run_projection_pushdown_node(mut opt, c_idx, opt.nodes[idx].proj_cols, mut pruned)
		}
		.node_project_exprs {
			c_idx := opt.nodes[idx].left
			fc := opt.nodes[c_idx].out_schema.field_count()
			mut child_need := []string{cap: fc + 1}
			defer {
				free_string_slice(mut child_need)
			}
			for i in 0 .. opt.nodes[idx].proj_exprs.len {
				mut cols := expr_collect_cols(&opt.nodes[idx].proj_exprs[i])
				for ci in 0 .. cols.len {
					append_unique_str(mut child_need, cols[ci])
				}
				free_string_slice(mut cols)
			}
			run_projection_pushdown_node(mut opt, c_idx, child_need, mut pruned)
		}
		.node_aggregate {
			c_idx := opt.nodes[idx].left
			fc := opt.nodes[c_idx].out_schema.field_count()
			mut child_need := []string{cap: fc + 1}
			defer {
				free_string_slice(mut child_need)
			}
			for i in 0 .. opt.nodes[idx].agg_keys.len {
				append_unique_str(mut child_need, opt.nodes[idx].agg_keys[i])
			}
			for i in 0 .. opt.nodes[idx].agg_specs.len {
				if opt.nodes[idx].agg_specs[i].kind != .count_all {
					append_unique_str(mut child_need, opt.nodes[idx].agg_specs[i].input_col)
				}
			}
			run_projection_pushdown_node(mut opt, c_idx, child_need, mut pruned)
		}
		.node_filter {
			c_idx := opt.nodes[idx].left
			fc := opt.nodes[c_idx].out_schema.field_count()
			mut child_need := []string{cap: fc + needed.len + 1}
			defer {
				free_string_slice(mut child_need)
			}
			for i in 0 .. needed.len {
				append_unique_str(mut child_need, needed[i])
			}
			for i in 0 .. opt.nodes[idx].preds.len {
				mut cols := expr_collect_cols(&opt.nodes[idx].preds[i])
				for ci in 0 .. cols.len {
					append_unique_str(mut child_need, cols[ci])
				}
				free_string_slice(mut cols)
			}
			run_projection_pushdown_node(mut opt, c_idx, child_need, mut pruned)
		}
		.node_sort {
			c_idx := opt.nodes[idx].left
			fc := opt.nodes[c_idx].out_schema.field_count()
			mut child_need := []string{cap: fc + needed.len + 1}
			defer {
				free_string_slice(mut child_need)
			}
			for i in 0 .. needed.len {
				append_unique_str(mut child_need, needed[i])
			}
			for i in 0 .. opt.nodes[idx].sort_keys.len {
				append_unique_str(mut child_need, opt.nodes[idx].sort_keys[i].column)
			}
			// Under .reject_nan, Sort validates all float columns (key and non-key) for parity
			// with unoptimized full sort; retain every f32/f64 input column.
			if opt.cfg.semantics.nan_policy == .reject_nan {
				for i := 0; i < fc; i++ {
					fv := opt.nodes[c_idx].out_schema.field_at(i) or { continue }
					if fv.kind == .f32_t || fv.kind == .f64_t {
						append_unique_str(mut child_need, fv.name)
					}
				}
			}
			run_projection_pushdown_node(mut opt, c_idx, child_need, mut pruned)
		}
		.node_limit {
			c_idx := opt.nodes[idx].left
			run_projection_pushdown_node(mut opt, c_idx, needed, mut pruned)
		}
		.node_join {
			l_idx := opt.nodes[idx].left
			r_idx := opt.nodes[idx].right
			l_fc := opt.nodes[l_idx].out_schema.field_count()
			r_fc := opt.nodes[r_idx].out_schema.field_count()
			mut l_need := []string{cap: l_fc + opt.nodes[idx].join_cfg.on_left.len + 1}
			mut r_need := []string{cap: r_fc + opt.nodes[idx].join_cfg.on_right.len + 1}
			defer {
				free_string_slice(mut l_need)
				free_string_slice(mut r_need)
			}
			for i in 0 .. opt.nodes[idx].join_cfg.on_left.len {
				append_unique_str(mut l_need, opt.nodes[idx].join_cfg.on_left[i])
				append_unique_str(mut r_need, opt.nodes[idx].join_cfg.on_right[i])
			}
			lpfx := opt.nodes[idx].join_cfg.left_prefix
			rpfx := opt.nodes[idx].join_cfg.right_prefix
			for i in 0 .. needed.len {
				col := needed[i]
				ln, lok := strip_col_prefix(col, lpfx)
				if lok && opt.nodes[l_idx].out_schema.field(ln) != none {
					append_unique_str(mut l_need, ln)
				}
				if lok && lpfx.len > 0 && ln.len > 0 {
					unsafe { ln.free() }
				}
				rn, rok := strip_col_prefix(col, rpfx)
				if rok && opt.nodes[r_idx].out_schema.field(rn) != none {
					append_unique_str(mut r_need, rn)
				}
				if rok && rpfx.len > 0 && rn.len > 0 {
					unsafe { rn.free() }
				}
			}
			run_projection_pushdown_node(mut opt, l_idx, l_need, mut pruned)
			run_projection_pushdown_node(mut opt, r_idx, r_need, mut pruned)
		}
	}
}

fn run_projection_pushdown(mut opt Plan) int {
	root_s := &opt.nodes[opt.root_idx].out_schema
	fc := root_s.field_count()
	mut root_need := []string{cap: fc}
	defer {
		free_string_slice(mut root_need)
	}
	for i := 0; i < fc; i++ {
		fv := root_s.field_at(i) or { continue }
		root_need << clone_owned_str(fv.name)
	}
	mut pruned := 0
	run_projection_pushdown_node(mut opt, opt.root_idx, root_need, mut &pruned)
	return pruned
}

fn refresh_out_schemas_after_projection(mut opt Plan, idx int) ! {
	if idx < 0 || idx >= opt.nodes.len {
		return
	}
	kind := opt.nodes[idx].kind
	match kind {
		.node_scan_batch, .node_scan_source {
			nc := opt.nodes[idx].needed_cols.len
			fc := opt.nodes[idx].out_schema.field_count()
			if nc > 0 && nc < fc {
				mut specs := []schema.FieldSpec{cap: nc}
				defer {
					if specs.cap > 0 {
						unsafe { specs.free() }
					}
				}
				for i in 0 .. nc {
					fv := opt.nodes[idx].out_schema.field(opt.nodes[idx].needed_cols[i]) or {
						return errors.new_literal(err_column_not_found, .not_found, 'needed column not found')
					}
					specs << schema.FieldSpec{
						id:          u32(i + 1)
						name:        fv.name
						kind:        fv.kind
						requirement: fv.requirement
						default_val: fv.default_val
						max_bytes:   fv.max_bytes
					}
				}
				new_s := derive_sequential_schema(opt.nodes[idx].out_schema.name(), specs)!
				opt.nodes[idx].out_schema.destroy()
				opt.nodes[idx].out_schema = new_s
			}
		}
		.node_filter, .node_sort, .node_limit {
			c_idx := opt.nodes[idx].left
			refresh_out_schemas_after_projection(mut opt, c_idx)!
			new_s := clone_schema_exact(&opt.nodes[c_idx].out_schema)!
			opt.nodes[idx].out_schema.destroy()
			opt.nodes[idx].out_schema = new_s
		}
		.node_join {
			l_idx := opt.nodes[idx].left
			r_idx := opt.nodes[idx].right
			refresh_out_schemas_after_projection(mut opt, l_idx)!
			refresh_out_schemas_after_projection(mut opt, r_idx)!
			new_s := derive_join_output_schema(&opt.nodes[l_idx].out_schema, &opt.nodes[r_idx].out_schema,
				opt.nodes[idx].join_cfg)!
			opt.nodes[idx].out_schema.destroy()
			opt.nodes[idx].out_schema = new_s
		}
		.node_project, .node_project_exprs, .node_aggregate {
			refresh_out_schemas_after_projection(mut opt, opt.nodes[idx].left)!
		}
	}
}

fn run_topn_pushdown(mut opt Plan) int {
	n := opt.nodes.len
	if n == 0 || opt.root_idx < 0 || opt.root_idx >= n {
		return 0
	}
	mut vis := []bool{len: n, init: false}
	defer {
		unsafe { vis.free() }
	}
	mark_reachable_nodes(opt.nodes, opt.root_idx, mut vis)
	mut fused := 0
	for i := 0; i < n; i++ {
		if !vis[i] || opt.nodes[i].kind != .node_limit {
			continue
		}
		c_idx := opt.nodes[i].left
		if c_idx >= 0 && c_idx < n && opt.nodes[c_idx].kind == .node_sort
			&& !opt.nodes[i].topn_enabled {
			opt.nodes[i].topn_enabled = true
			fused++
		}
	}
	return fused
}

// optimize returns an independent optimized Plan without mutating plan.
pub fn optimize(plan &Plan, cfg OptimizerConfig) !Plan {
	opt, _ := optimize_with_report(plan, cfg)!
	return opt
}

// optimize_with_report returns an independent optimized Plan and rewrite diagnostics.
pub fn optimize_with_report(plan &Plan, cfg OptimizerConfig) !(Plan, OptimizerReport) {
	cfg.validate()!
	if plan == unsafe { nil } || !plan.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized plan')
	}
	if plan.has_source && plan.source_used {
		return errors.new_literal(err_closed, .closed, 'scan_source plan already executed')
	}
	mut opt := plan_copy_internal(plan)!
	mut ok := false
	defer {
		if !ok {
			opt.destroy()
		}
	}
	if cfg.mode == .disabled {
		opt.optimized = false
		ok = true
		if plan.has_source {
			mut mp := unsafe { &Plan(plan) }
			mp.source_used = true
		}
		return opt, OptimizerReport{}
	}
	mut folded := 0
	if cfg.constant_folding {
		folded = run_constant_folding(mut opt)!
	}
	mut pushed := 0
	if cfg.predicate_pushdown {
		pushed = run_predicate_pushdown(mut opt)!
	}
	mut fused := 0
	if cfg.filter_fusion {
		fused = run_filter_fusion(mut opt)
	}
	mut pruned := 0
	if cfg.projection_pushdown {
		pruned = run_projection_pushdown(mut opt)
		refresh_out_schemas_after_projection(mut opt, opt.root_idx)!
	}
	compact_plan_nodes(mut opt)
	mut topn_fused := 0
	if cfg.topn_pushdown {
		topn_fused = run_topn_pushdown(mut opt)
	}
	opt.optimized = true
	ok = true
	if plan.has_source {
		mut mp := unsafe { &Plan(plan) }
		mp.source_used = true
	}
	return opt, OptimizerReport{
		predicates_pushed:  pushed
		projections_pruned: pruned
		filters_fused:      fused
		constants_folded:   folded
		topn_fused:         topn_fused
	}
}
