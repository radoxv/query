module query

import base.errors
import codec.schema
import flow
import query.columnar

// PlanConfig configures operator/expression ceilings and binds PlanSemantics once onto a Plan.
pub struct PlanConfig {
pub:
	max_nodes      int
	max_expr_nodes int
	semantics      PlanSemantics
}

// validate checks positive ceilings and explicit PlanSemantics.
pub fn (c PlanConfig) validate() ! {
	if c.max_nodes <= 0 || c.max_expr_nodes <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'plan limits must be positive')
	}
	c.semantics.validate()!
}

// PlanOpKind identifies a logical operator inside PlanDescriptor.
pub enum PlanOpKind {
	unset
	scan_batch
	scan_source
	filter
	project
	project_exprs
	aggregate
	join
	sort
	limit
}

// PlanOpSummary is a versioned typed summary of one logical operator in PlanDescriptor.
pub struct PlanOpSummary {
pub:
	op_id     int
	kind      PlanOpKind
	child_a   int
	child_b   int
	join_kind JoinKind
	detail    string
}

// PlanDescriptor is a versioned, typed read-only plan description passed to ExternalEngineRef.
// Call destroy() idempotently under -gc none when constructed via Plan.descriptor().
pub struct PlanDescriptor {
pub:
	descriptor_version u32
	semantics          PlanSemantics
	input_count        int
	explain_text       string
mut:
	ops         []PlanOpSummary
	out_schema  schema.Schema
	initialized bool
}

// op_count returns the number of operators in d.
pub fn (d &PlanDescriptor) op_count() int {
	return if d.initialized { d.ops.len } else { 0 }
}

// op_at returns operator summary at index.
pub fn (d &PlanDescriptor) op_at(index int) !PlanOpSummary {
	if !d.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized plan descriptor')
	}
	if index < 0 || index >= d.ops.len {
		return errors.new_literal(err_invalid_config, .invalid_input, 'plan op index out of bounds')
	}
	return d.ops[index]
}

// output_schema clones d's expected output schema.
pub fn (d &PlanDescriptor) output_schema() !schema.Schema {
	if !d.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized plan descriptor')
	}
	return clone_schema_exact(&d.out_schema)
}

// destroy releases owned strings, op list, and schema idempotently.
pub fn (mut d PlanDescriptor) destroy() {
	for i in 0 .. d.ops.len {
		if d.ops[i].detail.len > 0 {
			unsafe { d.ops[i].detail.free() }
		}
	}
	if d.ops.cap > 0 {
		unsafe { d.ops.free() }
	}
	if d.explain_text.len > 0 {
		unsafe { d.explain_text.free() }
	}
	d.out_schema.destroy()
	d = PlanDescriptor{}
}

// SortKey specifies one ordering column with explicit direction and NULL ordering.
pub struct SortKey {
pub:
	column    string
	direction SortDirection
	nulls     NullOrder
}

// validate verifies non-empty column name and explicit SortDirection/NullOrder.
pub fn (k SortKey) validate() ! {
	if k.column == '' || k.direction == .unset || k.nulls == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid sort key')
	}
}

// AggSpec specifies one aggregation output column for Plan.group_by.
pub struct AggSpec {
pub:
	kind        AggKind
	input_col   string
	output_name string
}

// validate verifies explicit AggKind, non-empty output_name, and input_col when required.
pub fn (a AggSpec) validate() ! {
	if a.kind == .unset || a.output_name == '' {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid aggregate spec')
	}
	if a.kind != .count_all && a.input_col == '' {
		return errors.new_literal(err_invalid_config, .invalid_input, 'aggregate requires input_col')
	}
}

// JoinConfig configures Plan.join with explicit JoinKind, keys, and NullMatchPolicy.
pub struct JoinConfig {
pub:
	kind         JoinKind
	on_left      []string
	on_right     []string
	null_match   NullMatchPolicy
	left_prefix  string
	right_prefix string
}

// validate checks explicit join policies and equal-length non-empty key lists.
pub fn (c JoinConfig) validate() ! {
	if c.kind == .unset || c.null_match == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'join policies must not be unset')
	}
	if c.on_left.len == 0 || c.on_left.len != c.on_right.len {
		return errors.new_literal(err_invalid_config, .invalid_input, 'join key lists must be non-empty and equal length')
	}
	for i in 0 .. c.on_left.len {
		if c.on_left[i] == '' || c.on_right[i] == '' {
			return errors.new_literal(err_invalid_config, .invalid_input, 'join key column names must not be empty')
		}
	}
}

enum PlanNodeKind {
	node_scan_batch
	node_scan_source
	node_filter
	node_project
	node_project_exprs
	node_aggregate
	node_join
	node_sort
	node_limit
}

struct PlanNode {
mut:
	kind                 PlanNodeKind
	left                 int = -1
	right                int = -1
	out_schema           schema.Schema
	declared_schema      schema.Schema
	batches              []columnar.Batch
	source               flow.SourceRef[columnar.Batch]
	source_bound         bool
	needed_cols          []string
	preserve_cardinality bool
	preds                []Expr
	proj_cols            []string
	proj_names           []string
	proj_exprs           []Expr
	agg_keys             []string
	agg_specs            []AggSpec
	join_cfg             JoinConfig
	sort_keys            []SortKey
	limit_offset         int
	limit_count          int
	topn_enabled         bool
}

fn free_string_slice(mut arr []string) {
	for i in 0 .. arr.len {
		if arr[i].len > 0 {
			unsafe { arr[i].free() }
		}
	}
	if arr.cap > 0 {
		unsafe { (&array(&arr)).free() }
	}
}

fn clone_expr_owned(e &Expr) !Expr {
	return e.clone()
}

fn clone_string_slice(src []string) []string {
	mut dst := []string{cap: src.len}
	for i in 0 .. src.len {
		dst << clone_owned_str(src[i])
	}
	return dst
}

fn destroy_plan_node(mut n PlanNode) {
	n.out_schema.destroy()
	n.declared_schema.destroy()
	for i in 0 .. n.batches.len {
		n.batches[i].destroy()
	}
	if n.batches.cap > 0 {
		unsafe { n.batches.free() }
	}
	free_string_slice(mut n.needed_cols)
	for i in 0 .. n.preds.len {
		n.preds[i].destroy()
	}
	if n.preds.cap > 0 {
		unsafe { n.preds.free() }
	}
	free_string_slice(mut n.proj_cols)
	free_string_slice(mut n.proj_names)
	for i in 0 .. n.proj_exprs.len {
		n.proj_exprs[i].destroy()
	}
	if n.proj_exprs.cap > 0 {
		unsafe { n.proj_exprs.free() }
	}
	free_string_slice(mut n.agg_keys)
	for i in 0 .. n.agg_specs.len {
		if n.agg_specs[i].input_col.len > 0 {
			unsafe { n.agg_specs[i].input_col.free() }
		}
		if n.agg_specs[i].output_name.len > 0 {
			unsafe { n.agg_specs[i].output_name.free() }
		}
	}
	if n.agg_specs.cap > 0 {
		unsafe { n.agg_specs.free() }
	}
	free_string_slice(mut n.join_cfg.on_left)
	free_string_slice(mut n.join_cfg.on_right)
	if n.join_cfg.left_prefix.len > 0 {
		unsafe { n.join_cfg.left_prefix.free() }
	}
	if n.join_cfg.right_prefix.len > 0 {
		unsafe { n.join_cfg.right_prefix.free() }
	}
	for i in 0 .. n.sort_keys.len {
		if n.sort_keys[i].column.len > 0 {
			unsafe { n.sort_keys[i].column.free() }
		}
	}
	if n.sort_keys.cap > 0 {
		unsafe { n.sort_keys.free() }
	}
	n = PlanNode{}
}

fn clone_plan_node(n &PlanNode) !PlanNode {
	mut res := PlanNode{
		kind:                 n.kind
		left:                 n.left
		right:                n.right
		source:               n.source
		source_bound:         n.source_bound
		preserve_cardinality: n.preserve_cardinality
		limit_offset:         n.limit_offset
		limit_count:          n.limit_count
		topn_enabled:         n.topn_enabled
	}
	mut ok := false
	defer {
		if !ok {
			destroy_plan_node(mut res)
		}
	}
	res.out_schema = clone_schema_exact(&n.out_schema)!
	if n.declared_schema.is_valid() {
		res.declared_schema = clone_schema_exact(&n.declared_schema)!
	}
	if n.batches.len > 0 {
		res.batches = []columnar.Batch{cap: n.batches.len}
		for i in 0 .. n.batches.len {
			res.batches << n.batches[i].slice(0, n.batches[i].row_count())!
		}
	}
	if n.needed_cols.len > 0 {
		res.needed_cols = clone_string_slice(n.needed_cols)
	}
	if n.preds.len > 0 {
		res.preds = []Expr{cap: n.preds.len}
		for i in 0 .. n.preds.len {
			res.preds << clone_expr_owned(&n.preds[i])!
		}
	}
	if n.proj_cols.len > 0 {
		res.proj_cols = clone_string_slice(n.proj_cols)
	}
	if n.proj_names.len > 0 {
		res.proj_names = clone_string_slice(n.proj_names)
	}
	if n.proj_exprs.len > 0 {
		res.proj_exprs = []Expr{cap: n.proj_exprs.len}
		for i in 0 .. n.proj_exprs.len {
			res.proj_exprs << clone_expr_owned(&n.proj_exprs[i])!
		}
	}
	if n.agg_keys.len > 0 {
		res.agg_keys = clone_string_slice(n.agg_keys)
	}
	if n.agg_specs.len > 0 {
		res.agg_specs = []AggSpec{cap: n.agg_specs.len}
		for i in 0 .. n.agg_specs.len {
			res.agg_specs << AggSpec{
				kind:        n.agg_specs[i].kind
				input_col:   clone_owned_str(n.agg_specs[i].input_col)
				output_name: clone_owned_str(n.agg_specs[i].output_name)
			}
		}
	}
	if n.join_cfg.kind != .unset {
		res.join_cfg = JoinConfig{
			kind:         n.join_cfg.kind
			on_left:      clone_string_slice(n.join_cfg.on_left)
			on_right:     clone_string_slice(n.join_cfg.on_right)
			null_match:   n.join_cfg.null_match
			left_prefix:  clone_owned_str(n.join_cfg.left_prefix)
			right_prefix: clone_owned_str(n.join_cfg.right_prefix)
		}
	}
	if n.sort_keys.len > 0 {
		res.sort_keys = []SortKey{cap: n.sort_keys.len}
		for i in 0 .. n.sort_keys.len {
			res.sort_keys << SortKey{
				column:    clone_owned_str(n.sort_keys[i].column)
				direction: n.sort_keys[i].direction
				nulls:     n.sort_keys[i].nulls
			}
		}
	}
	ok = true
	return res
}

// Plan is an error-atomic logical query plan over retained immutable columnar.Batch
// handles or a single-pass flow.SourceRef[columnar.Batch].
// Single owner; call destroy() idempotently under -gc none.
pub struct Plan {
mut:
	cfg                PlanConfig
	nodes              []PlanNode
	root_idx           int = -1
	optimized          bool
	has_source         bool
	has_unbound_schema bool
	source_used        bool
	nodes_count        int
	initialized        bool
}

// scan_batch starts a logical Plan retaining an O(columns) refcount hold on batch.
// Safe even if caller destroys batch immediately after scan_batch returns.
pub fn scan_batch(batch &columnar.Batch, cfg PlanConfig) !Plan {
	cfg.validate()!
	if batch == unsafe { nil } || !batch.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch')
	}
	mut s := batch.clone_schema()!
	mut ok := false
	defer {
		if !ok {
			s.destroy()
		}
	}
	mut b_copy := batch.slice(0, batch.row_count())!
	mut nodes := []PlanNode{cap: cfg.max_nodes}
	mut batches := []columnar.Batch{cap: 1}
	batches << b_copy
	nodes << PlanNode{
		kind:       .node_scan_batch
		out_schema: s
		batches:    batches
	}
	ok = true
	return Plan{
		cfg:         cfg
		nodes:       nodes
		root_idx:    0
		nodes_count: 1
		initialized: true
	}
}

// scan_batches starts a logical Plan retaining O(columns) refcount holds on equal-schema batches.
pub fn scan_batches(batches []&columnar.Batch, cfg PlanConfig) !Plan {
	cfg.validate()!
	if batches.len == 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'batches cannot be empty')
	}
	for i in 0 .. batches.len {
		if batches[i] == unsafe { nil } || !batches[i].is_valid() {
			return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch in scan_batches')
		}
	}
	fp0 := batches[0].schema_fingerprint()!
	for i := 1; i < batches.len; i++ {
		fpi := batches[i].schema_fingerprint()!
		if fpi != fp0 {
			return errors.new_literal(err_schema_mismatch, .conflict, 'batch schema mismatch in scan_batches')
		}
	}
	mut s := batches[0].clone_schema()!
	mut retained := []columnar.Batch{cap: batches.len}
	mut ok := false
	defer {
		if !ok {
			s.destroy()
			for i in 0 .. retained.len {
				retained[i].destroy()
			}
			if retained.cap > 0 {
				unsafe { retained.free() }
			}
		}
	}
	for i in 0 .. batches.len {
		retained << batches[i].slice(0, batches[i].row_count())!
	}
	mut nodes := []PlanNode{cap: cfg.max_nodes}
	nodes << PlanNode{
		kind:       .node_scan_batch
		out_schema: s
		batches:    retained
	}
	ok = true
	return Plan{
		cfg:         cfg
		nodes:       nodes
		root_idx:    0
		nodes_count: 1
		initialized: true
	}
}

// scan_source starts a single-execution logical Plan pulling batches from source.
// Source-backed plans cannot be cloned or executed more than once.
pub fn scan_source(s &schema.Schema, source flow.SourceRef[columnar.Batch], cfg PlanConfig) !Plan {
	cfg.validate()!
	if s == unsafe { nil } || !s.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'invalid schema')
	}
	mut cs := clone_schema_exact(s)!
	mut ds := clone_schema_exact(s) or {
		cs.destroy()
		return err
	}
	mut nodes := []PlanNode{cap: cfg.max_nodes}
	nodes << PlanNode{
		kind:            .node_scan_source
		out_schema:      cs
		declared_schema: ds
		source:          source
		source_bound:    true
	}
	return Plan{
		cfg:         cfg
		nodes:       nodes
		root_idx:    0
		has_source:  true
		nodes_count: 1
		initialized: true
	}
}

// scan_schema starts a source-neutral logical Plan for lazy streaming via Plan.open_pull.
// Unlike scan_source, it holds no pre-bound flow.SourceRef and may be cloned, optimized,
// and opened against distinct query.SourceRef instances via open_pull().
pub fn scan_schema(s &schema.Schema, cfg PlanConfig) !Plan {
	cfg.validate()!
	if s == unsafe { nil } || !s.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'invalid schema')
	}
	mut cs := clone_schema_exact(s)!
	mut ds := clone_schema_exact(s) or {
		cs.destroy()
		return err
	}
	mut nodes := []PlanNode{cap: cfg.max_nodes}
	nodes << PlanNode{
		kind:            .node_scan_source
		out_schema:      cs
		declared_schema: ds
		source_bound:    false
	}
	return Plan{
		cfg:                cfg
		nodes:              nodes
		root_idx:           0
		has_source:         false
		has_unbound_schema: true
		nodes_count:        1
		initialized:        true
	}
}

// filter appends an error-atomic logical Filter node (cloning pred into p).
pub fn (mut p Plan) filter(pred &Expr) ! {
	if !p.initialized || p.root_idx < 0 || p.root_idx >= p.nodes.len {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized plan')
	}
	if pred == unsafe { nil } || !pred.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized filter predicate')
	}
	if p.nodes.len >= p.cfg.max_nodes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'plan max_nodes exceeded')
	}
	if pred.node_count() > p.cfg.max_expr_nodes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'expr max_expr_nodes exceeded')
	}
	cur_schema := &p.nodes[p.root_idx].out_schema
	fk := pred.validate_against(cur_schema)!
	if fk != .bool_t && fk != .unset {
		return errors.new_literal(err_type_mismatch, .invalid_input, 'filter predicate must return bool')
	}
	mut pred_copy := pred.clone()!
	mut ok := false
	defer {
		if !ok {
			pred_copy.destroy()
		}
	}
	mut out_s := clone_schema_exact(cur_schema)!
	mut preds := []Expr{cap: 1}
	preds << pred_copy
	if p.nodes.len >= p.nodes.cap {
		out_s.destroy()
		unsafe { preds.free() }
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'plan node capacity exceeded')
	}
	new_idx := p.nodes.len
	p.nodes << PlanNode{
		kind:       .node_filter
		left:       p.root_idx
		out_schema: out_s
		preds:      preds
	}
	ok = true
	p.root_idx = new_idx
	p.nodes_count = p.nodes.len
}

// project appends an error-atomic logical Project node assigning sequential 1-based output IDs.
pub fn (mut p Plan) project(columns []string) ! {
	if !p.initialized || p.root_idx < 0 || p.root_idx >= p.nodes.len {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized plan')
	}
	if columns.len == 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'project columns cannot be empty')
	}
	if p.nodes.len >= p.cfg.max_nodes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'plan max_nodes exceeded')
	}
	cur_schema := &p.nodes[p.root_idx].out_schema
	mut specs := []schema.FieldSpec{cap: columns.len}
	defer {
		unsafe { specs.free() }
	}
	for i in 0 .. columns.len {
		name := columns[i]
		if name == '' {
			return errors.new_literal(err_invalid_config, .invalid_input, 'project column name cannot be empty')
		}
		for j in 0 .. i {
			if columns[j] == name {
				return errors.new_literal(err_duplicate_column, .conflict, 'duplicate column in project')
			}
		}
		fv := cur_schema.field(name) or {
			return errors.new_literal(err_column_not_found, .not_found, 'project column not found')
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
	mut out_s := derive_sequential_schema_ver(cur_schema.name(), cur_schema.version(),
		specs)!
	mut ok := false
	defer {
		if !ok {
			out_s.destroy()
		}
	}
	mut pcols := clone_string_slice(columns)
	new_idx := p.nodes.len
	p.nodes << PlanNode{
		kind:       .node_project
		left:       p.root_idx
		out_schema: out_s
		proj_cols:  pcols
	}
	ok = true
	p.root_idx = new_idx
	p.nodes_count = p.nodes.len
}

// project_exprs appends a computed projection assigning sequential 1-based output IDs.
pub fn (mut p Plan) project_exprs(names []string, exprs []&Expr) ! {
	if !p.initialized || p.root_idx < 0 || p.root_idx >= p.nodes.len {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized plan')
	}
	if names.len == 0 || names.len != exprs.len {
		return errors.new_literal(err_invalid_config, .invalid_input, 'project_exprs names and exprs must be non-empty and equal length')
	}
	if p.nodes.len >= p.cfg.max_nodes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'plan max_nodes exceeded')
	}
	cur_schema := &p.nodes[p.root_idx].out_schema
	mut specs := []schema.FieldSpec{cap: names.len}
	defer {
		unsafe { specs.free() }
	}
	for i in 0 .. names.len {
		name := names[i]
		if name == '' {
			return errors.new_literal(err_invalid_config, .invalid_input, 'project_exprs name cannot be empty')
		}
		for j in 0 .. i {
			if names[j] == name {
				return errors.new_literal(err_duplicate_column, .conflict, 'duplicate column in project_exprs')
			}
		}
		e := exprs[i]
		if e == unsafe { nil } || !e.is_valid() {
			return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized expr in project_exprs')
		}
		if e.node_count() > p.cfg.max_expr_nodes {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'expr max_expr_nodes exceeded')
		}
		mut fk := e.validate_against(cur_schema)!
		if fk == .unset {
			fk = .bool_t
		}
		specs << schema.FieldSpec{
			id:          u32(i + 1)
			name:        name
			kind:        fk
			requirement: .optional
		}
	}
	mut out_s := derive_sequential_schema(cur_schema.name(), specs)!
	mut cloned_exprs := []Expr{cap: exprs.len}
	mut ok := false
	defer {
		if !ok {
			out_s.destroy()
			for i in 0 .. cloned_exprs.len {
				cloned_exprs[i].destroy()
			}
			if cloned_exprs.cap > 0 {
				unsafe { cloned_exprs.free() }
			}
		}
	}
	for i in 0 .. exprs.len {
		cloned_exprs << clone_expr_owned(exprs[i])!
	}
	mut pnames := clone_string_slice(names)
	new_idx := p.nodes.len
	p.nodes << PlanNode{
		kind:       .node_project_exprs
		left:       p.root_idx
		out_schema: out_s
		proj_names: pnames
		proj_exprs: cloned_exprs
	}
	ok = true
	p.root_idx = new_idx
	p.nodes_count = p.nodes.len
}

fn agg_output_kind(kind AggKind, input_kind schema.FieldKind) !(schema.FieldKind, schema.FieldRequirement) {
	return match kind {
		.count_all {
			schema.FieldKind.i64_t, schema.FieldRequirement.required
		}
		.count {
			if input_kind !in [.bool_t, .i32_t, .i64_t, .u64_t, .f32_t, .f64_t, .string_t] {
				return errors.new_literal(err_type_mismatch, .invalid_input, 'unsupported column type for count')
			}
			schema.FieldKind.i64_t, schema.FieldRequirement.required
		}
		.avg, .variance_pop, .variance_sample {
			if input_kind !in [.i32_t, .i64_t, .u64_t, .f32_t, .f64_t] {
				return errors.new_literal(err_type_mismatch, .invalid_input, 'numeric column required for avg/variance')
			}
			schema.FieldKind.f64_t, schema.FieldRequirement.optional
		}
		.sum {
			match input_kind {
				.i32_t, .i64_t { schema.FieldKind.i64_t, schema.FieldRequirement.optional }
				.u64_t { schema.FieldKind.u64_t, schema.FieldRequirement.optional }
				.f32_t, .f64_t { schema.FieldKind.f64_t, schema.FieldRequirement.optional }
				else {
					return errors.new_literal(err_type_mismatch, .invalid_input, 'numeric column required for sum')
				}
			}
		}
		.min, .max {
			if input_kind !in [.bool_t, .i32_t, .i64_t, .u64_t, .f32_t, .f64_t, .string_t] {
				return errors.new_literal(err_type_mismatch, .invalid_input, 'unsupported column type for min/max')
			}
			input_kind, schema.FieldRequirement.optional
		}
		.unset {
			return errors.new_literal(err_invalid_config, .invalid_input, 'agg kind must not be unset')
		}
	}
}

// group_by appends a hash aggregation operator assigning sequential 1-based output IDs.
pub fn (mut p Plan) group_by(keys []string, aggs []AggSpec) ! {
	if !p.initialized || p.root_idx < 0 || p.root_idx >= p.nodes.len {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized plan')
	}
	if keys.len == 0 && aggs.len == 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'group_by requires keys or aggs')
	}
	if p.nodes.len >= p.cfg.max_nodes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'plan max_nodes exceeded')
	}
	cur_schema := &p.nodes[p.root_idx].out_schema
	total_out := keys.len + aggs.len
	mut specs := []schema.FieldSpec{cap: total_out}
	defer {
		unsafe { specs.free() }
	}
	for i in 0 .. keys.len {
		k := keys[i]
		if k == '' {
			return errors.new_literal(err_invalid_config, .invalid_input, 'group_by key cannot be empty')
		}
		for j in 0 .. i {
			if keys[j] == k {
				return errors.new_literal(err_duplicate_column, .conflict, 'duplicate group_by key')
			}
		}
		fv := cur_schema.field(k) or {
			return errors.new_literal(err_column_not_found, .not_found, 'group_by key column not found')
		}
		if fv.kind !in [.bool_t, .i32_t, .i64_t, .u64_t, .f32_t, .f64_t, .string_t] {
			return errors.new_literal(err_type_mismatch, .invalid_input, 'unsupported group_by key column type')
		}
		specs << schema.FieldSpec{
			id:          u32(specs.len + 1)
			name:        fv.name
			kind:        fv.kind
			requirement: fv.requirement
		}
	}
	for i in 0 .. aggs.len {
		a := aggs[i]
		a.validate()!
		for j in 0 .. specs.len {
			if specs[j].name == a.output_name {
				return errors.new_literal(err_duplicate_column, .conflict, 'duplicate output column in group_by')
			}
		}
		mut in_kind := schema.FieldKind.i64_t
		if a.kind != .count_all {
			fv := cur_schema.field(a.input_col) or {
				return errors.new_literal(err_column_not_found, .not_found, 'agg input column not found')
			}
			in_kind = fv.kind
		}
		okind, oreq := agg_output_kind(a.kind, in_kind)!
		specs << schema.FieldSpec{
			id:          u32(specs.len + 1)
			name:        a.output_name
			kind:        okind
			requirement: oreq
		}
	}
	mut out_s := derive_sequential_schema(cur_schema.name(), specs)!
	mut ok := false
	defer {
		if !ok {
			out_s.destroy()
		}
	}
	mut ckeys := clone_string_slice(keys)
	mut caggs := []AggSpec{cap: aggs.len}
	for i in 0 .. aggs.len {
		caggs << AggSpec{
			kind:        aggs[i].kind
			input_col:   clone_owned_str(aggs[i].input_col)
			output_name: clone_owned_str(aggs[i].output_name)
		}
	}
	new_idx := p.nodes.len
	p.nodes << PlanNode{
		kind:       .node_aggregate
		left:       p.root_idx
		out_schema: out_s
		agg_keys:   ckeys
		agg_specs:  caggs
	}
	ok = true
	p.root_idx = new_idx
	p.nodes_count = p.nodes.len
}

// join embeds an owned clone of right into p (rejecting mismatched PlanSemantics or duplicate column names).
pub fn (mut p Plan) join(right &Plan, cfg JoinConfig) ! {
	cfg.validate()!
	if !p.initialized || p.root_idx < 0 || p.root_idx >= p.nodes.len {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized left plan')
	}
	if right == unsafe { nil } || !right.is_valid() || right.root_idx < 0 || right.root_idx >= right.nodes.len {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized right plan')
	}
	if !p.cfg.semantics.equals(right.cfg.semantics) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'join plans must have identical PlanSemantics')
	}
	if right.has_source || right.has_unbound_schema {
		return errors.new_literal(err_unsupported, .unsupported, 'cannot embed source-backed plan as join right side')
	}
	if p.nodes.len + right.nodes.len + 1 > p.cfg.max_nodes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'plan max_nodes exceeded by join')
	}
	ls := &p.nodes[p.root_idx].out_schema
	rs := &right.nodes[right.root_idx].out_schema
	for i in 0 .. cfg.on_left.len {
		lfv := ls.field(cfg.on_left[i]) or {
			return errors.new_literal(err_column_not_found, .not_found, 'left join key not found')
		}
		rfv := rs.field(cfg.on_right[i]) or {
			return errors.new_literal(err_column_not_found, .not_found, 'right join key not found')
		}
		if lfv.kind != rfv.kind {
			return errors.new_literal(err_type_mismatch, .invalid_input, 'join key types must match')
		}
		if lfv.kind !in [.bool_t, .i32_t, .i64_t, .u64_t, .f32_t, .f64_t, .string_t] {
			return errors.new_literal(err_type_mismatch, .invalid_input, 'unsupported join key column type')
		}
	}
	ln := ls.field_count()
	rn := rs.field_count()
	semi_or_anti := cfg.kind == .left_semi || cfg.kind == .left_anti
	out_cap := if semi_or_anti { ln } else { ln + rn }
	mut specs := []schema.FieldSpec{cap: out_cap}
	mut spec_names := []string{cap: out_cap}
	defer {
		for i in 0 .. spec_names.len {
			if spec_names[i].len > 0 {
				unsafe { spec_names[i].free() }
			}
		}
		if spec_names.cap > 0 {
			unsafe { (&array(&spec_names)).free() }
		}
		if specs.cap > 0 {
			unsafe { specs.free() }
		}
	}
	for i := 0; i < ln; i++ {
		fv := ls.field_at(i)!
		oname := concat_prefixed(cfg.left_prefix, fv.name)
		for j in 0 .. spec_names.len {
			if spec_names[j] == oname {
				if oname.len > 0 {
					unsafe { oname.free() }
				}
				return errors.new_literal(err_duplicate_column, .conflict, 'duplicate column in join output')
			}
		}
		spec_names << oname
		req := if cfg.kind == .right_outer || cfg.kind == .full_outer {
			schema.FieldRequirement.optional
		} else {
			fv.requirement
		}
		specs << schema.FieldSpec{
			id:          u32(specs.len + 1)
			name:        oname
			kind:        fv.kind
			requirement: req
		}
	}
	if !semi_or_anti {
		for i := 0; i < rn; i++ {
			fv := rs.field_at(i)!
			oname := concat_prefixed(cfg.right_prefix, fv.name)
			for j in 0 .. spec_names.len {
				if spec_names[j] == oname {
					if oname.len > 0 {
						unsafe { oname.free() }
					}
					return errors.new_literal(err_duplicate_column, .conflict, 'duplicate column in join output')
				}
			}
			spec_names << oname
			req := if cfg.kind == .left_outer || cfg.kind == .full_outer {
				schema.FieldRequirement.optional
			} else {
				fv.requirement
			}
			specs << schema.FieldSpec{
				id:          u32(specs.len + 1)
				name:        oname
				kind:        fv.kind
				requirement: req
			}
		}
	}
	mut out_s := derive_sequential_schema(ls.name(), specs)!
	mut cloned_right := []PlanNode{cap: right.nodes.len}
	mut ok := false
	defer {
		if !ok {
			out_s.destroy()
			for i in 0 .. cloned_right.len {
				destroy_plan_node(mut cloned_right[i])
			}
			if cloned_right.cap > 0 {
				unsafe { cloned_right.free() }
			}
		}
	}
	offset := p.nodes.len
	for i in 0 .. right.nodes.len {
		mut cn := clone_plan_node(&right.nodes[i])!
		if cn.left >= 0 {
			cn.left += offset
		}
		if cn.right >= 0 {
			cn.right += offset
		}
		cloned_right << cn
	}
	if p.nodes.len + cloned_right.len + 1 > p.nodes.cap {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'plan node capacity exceeded')
	}
	for i in 0 .. cloned_right.len {
		p.nodes << cloned_right[i]
	}
	// Ownership of cloned_right elements transferred into p.nodes; free only container.
	unsafe { cloned_right.free() }
	cloned_right = []PlanNode{}
	jcfg := JoinConfig{
		kind:         cfg.kind
		on_left:      clone_string_slice(cfg.on_left)
		on_right:     clone_string_slice(cfg.on_right)
		null_match:   cfg.null_match
		left_prefix:  cfg.left_prefix.clone()
		right_prefix: cfg.right_prefix.clone()
	}
	new_idx := p.nodes.len
	p.nodes << PlanNode{
		kind:       .node_join
		left:       p.root_idx
		right:      offset + right.root_idx
		out_schema: out_s
		join_cfg:   jcfg
	}
	ok = true
	p.root_idx = new_idx
	p.nodes_count = p.nodes.len
}

// sort appends a total-order Sort operator with explicit direction and NULL placement.
pub fn (mut p Plan) sort(keys []SortKey) ! {
	if !p.initialized || p.root_idx < 0 || p.root_idx >= p.nodes.len {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized plan')
	}
	if keys.len == 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'sort keys cannot be empty')
	}
	if p.nodes.len >= p.cfg.max_nodes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'plan max_nodes exceeded')
	}
	cur_schema := &p.nodes[p.root_idx].out_schema
	for i in 0 .. keys.len {
		keys[i].validate()!
		fv := cur_schema.field(keys[i].column) or {
			return errors.new_literal(err_column_not_found, .not_found, 'sort column not found')
		}
		if fv.kind == .bytes_t || fv.kind == .unset {
			return errors.new_literal(err_type_mismatch, .invalid_input, 'unsupported sort key column type')
		}
	}
	mut out_s := clone_schema_exact(cur_schema)!
	mut skeys := []SortKey{cap: keys.len}
	for i in 0 .. keys.len {
		skeys << SortKey{
			column:    clone_owned_str(keys[i].column)
			direction: keys[i].direction
			nulls:     keys[i].nulls
		}
	}
	new_idx := p.nodes.len
	p.nodes << PlanNode{
		kind:       .node_sort
		left:       p.root_idx
		out_schema: out_s
		sort_keys:  skeys
	}
	p.root_idx = new_idx
	p.nodes_count = p.nodes.len
}

// limit appends an offset/count Limit operator (rejecting negative offset or count).
pub fn (mut p Plan) limit(offset int, count int) ! {
	if !p.initialized || p.root_idx < 0 || p.root_idx >= p.nodes.len {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized plan')
	}
	if offset < 0 || count < 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'limit offset and count must be non-negative')
	}
	if p.nodes.len >= p.cfg.max_nodes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'plan max_nodes exceeded')
	}
	cur_schema := &p.nodes[p.root_idx].out_schema
	mut out_s := clone_schema_exact(cur_schema)!
	new_idx := p.nodes.len
	p.nodes << PlanNode{
		kind:         .node_limit
		left:         p.root_idx
		out_schema:   out_s
		limit_offset: offset
		limit_count:  count
	}
	p.root_idx = new_idx
	p.nodes_count = p.nodes.len
}

// is_valid reports whether p is initialized and not destroyed.
pub fn (p &Plan) is_valid() bool {
	return p != unsafe { nil } && p.initialized && p.root_idx >= 0 && p.root_idx < p.nodes.len
}

// is_optimized reports whether p was produced by optimize() with mode == .enabled.
pub fn (p &Plan) is_optimized() bool {
	return p.is_valid() && p.optimized
}

// is_streaming reports whether p is valid and contains only non-blocking streaming
// operators (Scan, Filter, Project, ProjectExprs, Limit) eligible for PullCursor.
pub fn (p &Plan) is_streaming() bool {
	if !p.is_valid() {
		return false
	}
	mut idx := p.root_idx
	for idx >= 0 && idx < p.nodes.len {
		n := &p.nodes[idx]
		match n.kind {
			.node_scan_batch, .node_scan_source {
				return true
			}
			.node_filter, .node_project, .node_project_exprs, .node_limit {
				idx = n.left
			}
			.node_aggregate, .node_join, .node_sort {
				return false
			}
		}
	}
	return false
}

// semantics returns the pinned PlanSemantics bound to p.
pub fn (p &Plan) semantics() PlanSemantics {
	return p.cfg.semantics
}

// node_count returns the number of logical operator nodes in p.
pub fn (p &Plan) node_count() int {
	return if p.is_valid() { p.nodes_count } else { 0 }
}

// output_schema returns an owned clone of p's derived output codec.schema.Schema.
pub fn (p &Plan) output_schema() !schema.Schema {
	if !p.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized plan')
	}
	return clone_schema_exact(&p.nodes[p.root_idx].out_schema)
}

fn format_plan_node_detail(n &PlanNode, mut buf QueryStrBuf) {
	match n.kind {
		.node_scan_batch {
			buf.append_str('Scan(batches=')
			buf.append_i64(i64(n.batches.len))
			buf.append_str(', cols=[')
			if n.needed_cols.len > 0 {
				for i in 0 .. n.needed_cols.len {
					if i > 0 {
						buf.append_str(', ')
					}
					buf.append_str(n.needed_cols[i])
				}
			} else if n.preserve_cardinality {
				buf.append_str('], preserve_cardinality=true)')
				return
			} else {
				fc := n.out_schema.field_count()
				for i := 0; i < fc; i++ {
					if i > 0 {
						buf.append_str(', ')
					}
					fv := n.out_schema.field_at(i) or { continue }
					buf.append_str(fv.name)
				}
			}
			buf.append_str('])')
		}
		.node_scan_source {
			buf.append_str('ScanSource(cols=[')
			if n.needed_cols.len > 0 {
				for i in 0 .. n.needed_cols.len {
					if i > 0 {
						buf.append_str(', ')
					}
					buf.append_str(n.needed_cols[i])
				}
			} else if n.preserve_cardinality {
				buf.append_str('], preserve_cardinality=true)')
				return
			} else {
				fc := n.out_schema.field_count()
				for i := 0; i < fc; i++ {
					if i > 0 {
						buf.append_str(', ')
					}
					fv := n.out_schema.field_at(i) or { continue }
					buf.append_str(fv.name)
				}
			}
			buf.append_str('])')
		}
		.node_filter {
			buf.append_str('Filter(')
			for i in 0 .. n.preds.len {
				if i > 0 {
					buf.append_str(' AND ')
				}
				s := n.preds[i].format() or { '' }
				buf.append_str(s)
				if s.len > 0 {
					unsafe { s.free() }
				}
			}
			buf.append_str(')')
		}
		.node_project {
			buf.append_str('Project([')
			for i in 0 .. n.proj_cols.len {
				if i > 0 {
					buf.append_str(', ')
				}
				buf.append_str(n.proj_cols[i])
			}
			buf.append_str('])')
		}
		.node_project_exprs {
			buf.append_str('ProjectExprs([')
			for i in 0 .. n.proj_names.len {
				if i > 0 {
					buf.append_str(', ')
				}
				buf.append_str(n.proj_names[i])
				buf.append_str('=')
				s := n.proj_exprs[i].format() or { '' }
				buf.append_str(s)
				if s.len > 0 {
					unsafe { s.free() }
				}
			}
			buf.append_str('])')
		}
		.node_aggregate {
			buf.append_str('Aggregate(keys=[')
			for i in 0 .. n.agg_keys.len {
				if i > 0 {
					buf.append_str(', ')
				}
				buf.append_str(n.agg_keys[i])
			}
			buf.append_str('], aggs=[')
			for i in 0 .. n.agg_specs.len {
				if i > 0 {
					buf.append_str(', ')
				}
				buf.append_str(n.agg_specs[i].kind.str())
				buf.append_str('(')
				if n.agg_specs[i].kind == .count_all {
					buf.append_str('*')
				} else {
					buf.append_str(n.agg_specs[i].input_col)
				}
				buf.append_str(') AS ')
				buf.append_str(n.agg_specs[i].output_name)
			}
			buf.append_str('])')
		}
		.node_join {
			buf.append_str('Join(kind=')
			buf.append_str(n.join_cfg.kind.str())
			buf.append_str(', on_left=[')
			for i in 0 .. n.join_cfg.on_left.len {
				if i > 0 {
					buf.append_str(', ')
				}
				buf.append_str(n.join_cfg.on_left[i])
			}
			buf.append_str('], on_right=[')
			for i in 0 .. n.join_cfg.on_right.len {
				if i > 0 {
					buf.append_str(', ')
				}
				buf.append_str(n.join_cfg.on_right[i])
			}
			buf.append_str('], null_match=')
			buf.append_str(n.join_cfg.null_match.str())
			buf.append_str(', left_prefix=')
			buf.append_str(n.join_cfg.left_prefix)
			buf.append_str(', right_prefix=')
			buf.append_str(n.join_cfg.right_prefix)
			buf.append_str(')')
		}
		.node_sort {
			buf.append_str('Sort([')
			for i in 0 .. n.sort_keys.len {
				if i > 0 {
					buf.append_str(', ')
				}
				buf.append_str(n.sort_keys[i].column)
				buf.append_str(' ')
				buf.append_str(n.sort_keys[i].direction.str())
				buf.append_str(' ')
				buf.append_str(n.sort_keys[i].nulls.str())
			}
			buf.append_str('])')
		}
		.node_limit {
			buf.append_str('Limit(offset=')
			buf.append_i64(i64(n.limit_offset))
			buf.append_str(', count=')
			buf.append_i64(i64(n.limit_count))
			buf.append_str(')')
		}
	}
}

fn format_plan_tree(nodes []PlanNode, idx int, depth int, mut buf QueryStrBuf) {
	if idx < 0 || idx >= nodes.len {
		return
	}
	for i := 0; i < depth; i++ {
		buf.append_str('  ')
	}
	format_plan_node_detail(&nodes[idx], mut buf)
	if nodes[idx].left >= 0 {
		buf.append_str('\n')
		format_plan_tree(nodes, nodes[idx].left, depth + 1, mut buf)
	}
	if nodes[idx].right >= 0 {
		buf.append_str('\n')
		format_plan_tree(nodes, nodes[idx].right, depth + 1, mut buf)
	}
}

// explain renders a deterministic canonical multi-line plan description (caller frees under -gc none).
pub fn (p &Plan) explain() !string {
	if !p.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized plan')
	}
	mut buf := alloc_slot[QueryStrBuf]()!
	unsafe {
		*buf = new_query_str_buf(128)
	}
	format_plan_tree(p.nodes, p.root_idx, 0, mut buf)
	res := buf.to_string_and_destroy()
	free_slot(buf)
	return res
}

fn plan_node_kind_to_op_kind(k PlanNodeKind) PlanOpKind {
	return match k {
		.node_scan_batch { .scan_batch }
		.node_scan_source { .scan_source }
		.node_filter { .filter }
		.node_project { .project }
		.node_project_exprs { .project_exprs }
		.node_aggregate { .aggregate }
		.node_join { .join }
		.node_sort { .sort }
		.node_limit { .limit }
	}
}

// descriptor builds a versioned typed PlanDescriptor for external engine adapters.
pub fn (p &Plan) descriptor() !PlanDescriptor {
	if !p.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized plan')
	}
	mut exp := p.explain()!
	mut out_s := p.output_schema() or {
		if exp.len > 0 {
			unsafe { exp.free() }
		}
		return err
	}
	mut ops := []PlanOpSummary{cap: p.nodes.len}
	mut ok := false
	defer {
		if !ok {
			if exp.len > 0 {
				unsafe { exp.free() }
			}
			out_s.destroy()
			for i in 0 .. ops.len {
				if ops[i].detail.len > 0 {
					unsafe { ops[i].detail.free() }
				}
			}
			if ops.cap > 0 {
				unsafe { ops.free() }
			}
		}
	}
	mut inputs := 0
	for i in 0 .. p.nodes.len {
		n := &p.nodes[i]
		if n.kind == .node_scan_batch || n.kind == .node_scan_source {
			inputs++
		}
		mut dbuf := alloc_slot[QueryStrBuf]()!
		unsafe {
			*dbuf = new_query_str_buf(64)
		}
		format_plan_node_detail(n, mut dbuf)
		detail := dbuf.to_string_and_destroy()
		free_slot(dbuf)
		ops << PlanOpSummary{
			op_id:     i
			kind:      plan_node_kind_to_op_kind(n.kind)
			child_a:   n.left
			child_b:   n.right
			join_kind: n.join_cfg.kind
			detail:    detail
		}
	}
	ok = true
	return PlanDescriptor{
		descriptor_version: 1
		semantics:          p.cfg.semantics
		input_count:        inputs
		explain_text:       exp
		ops:                ops
		out_schema:         out_s
		initialized:        true
	}
}

fn plan_copy_internal(p &Plan) !Plan {
	mut nodes := []PlanNode{cap: p.cfg.max_nodes}
	mut ok := false
	defer {
		if !ok {
			for i in 0 .. nodes.len {
				destroy_plan_node(mut nodes[i])
			}
			if nodes.cap > 0 {
				unsafe { nodes.free() }
			}
		}
	}
	for i in 0 .. p.nodes.len {
		nodes << clone_plan_node(&p.nodes[i])!
	}
	ok = true
	return Plan{
		cfg:                p.cfg
		nodes:              nodes
		root_idx:           p.root_idx
		optimized:          p.optimized
		has_source:         p.has_source
		has_unbound_schema: p.has_unbound_schema
		source_used:        p.source_used
		nodes_count:        p.nodes.len
		initialized:        true
	}
}

// clone creates an independent Plan (retaining batch refcounts; fails with err_unsupported on scan_source plans).
pub fn (p &Plan) clone() !Plan {
	if !p.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized plan')
	}
	if p.has_source {
		return errors.new_literal(err_unsupported, .unsupported, 'cannot clone scan_source plan')
	}
	return plan_copy_internal(p)
}

// destroy releases all owned operator nodes, expressions, and batch refcounts idempotently.
pub fn (mut p Plan) destroy() {
	for i in 0 .. p.nodes.len {
		destroy_plan_node(mut p.nodes[i])
	}
	if p.nodes.cap > 0 {
		unsafe { p.nodes.free() }
	}
	p = Plan{}
}
