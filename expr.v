module query

import base.errors
import codec.schema
import query.columnar
import sync.stdatomic

struct ArenaSeq {
mut:
	next u64 = 1
}

const g_arena_seq = ArenaSeq{}

fn next_spill_store_seq() u64 {
	return stdatomic.fetch_add_u64(unsafe { &g_arena_seq.next }, 1)
}

fn ceil_div_pos(n int, d int) int {
	if n <= 0 || d <= 0 {
		return 0
	}
	return n / d + if n % d != 0 { 1 } else { 0 }
}

fn ensure_u8_buf_cap(mut dst []u8, extra int) {
	if extra <= 0 {
		return
	}
	need := dst.len + extra
	if need <= dst.cap {
		return
	}
	mut new_cap := if dst.cap == 0 { 64 } else { dst.cap * 2 }
	for new_cap < need {
		if new_cap > max_int / 2 {
			new_cap = need
			break
		}
		new_cap *= 2
	}
	mut next := []u8{cap: new_cap}
	for b in dst {
		next << b
	}
	if dst.cap > 0 {
		unsafe { dst.free() }
	}
	unsafe {
		dst = next
	}
}

// ExprBuilderConfig configures explicit positive AST size and nesting depth ceilings.
pub struct ExprBuilderConfig {
pub:
	max_nodes int
	max_depth int
}

// validate checks that max_nodes and max_depth are strictly positive.
pub fn (c ExprBuilderConfig) validate() ! {
	if c.max_nodes <= 0 || c.max_depth <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'expr builder bounds must be positive')
	}
}

enum ExprOp {
	op_col
	op_lit
	op_eq
	op_ne
	op_lt
	op_le
	op_gt
	op_ge
	op_and
	op_or
	op_not
	op_is_null
	op_is_not_null
	op_add
	op_sub
	op_mul
	op_div
	op_coalesce
	op_cast
}

struct ExprNode {
	op        ExprOp
	left      int = -1
	right     int = -1
	depth     int = 1
	str_idx   int = -1
	scalar    Scalar
	cast_kind schema.FieldKind
}

// ExprId is a zero-heap arena-scoped handle to a node inside an ExprBuilder.
// Passing an ExprId to a different ExprBuilder fails closed with err_invalid_expr.
pub struct ExprId {
	arena_id u64
	idx      int
	valid    bool
}

// is_valid reports whether id refers to a constructed expression node.
pub fn (id ExprId) is_valid() bool {
	return id.valid && id.arena_id != 0
}

// ExprBuilder constructs nested expression ASTs without intermediate heap allocations.
// Single owner; call destroy() idempotently under -gc none.
pub struct ExprBuilder {
mut:
	arena_id    u64
	cfg         ExprBuilderConfig
	nodes       []ExprNode
	strings     []string
	initialized bool
}

// Expr is a flat, immutable, owned expression tree.
// Single owner; call destroy() idempotently under -gc none.
pub struct Expr {
mut:
	nodes       []ExprNode
	strings     []string
	root        int = -1
	count       int
	initialized bool
}

// new_expr_builder constructs a bounded ExprBuilder with a unique arena_id.
pub fn new_expr_builder(cfg ExprBuilderConfig) !ExprBuilder {
	cfg.validate()!
	mut seq := unsafe { &ArenaSeq(&g_arena_seq) }
	id := stdatomic.fetch_add_u64(&seq.next, 1)
	if id == max_u64 || id == 0 {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'expr arena_id sequence exhausted')
	}
	return ExprBuilder{
		arena_id:    id
		cfg:         cfg
		nodes:       []ExprNode{cap: cfg.max_nodes}
		strings:     []string{cap: cfg.max_nodes}
		initialized: true
	}
}

fn (eb &ExprBuilder) check_id(id ExprId) !int {
	if !eb.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized expr builder')
	}
	if !id.valid || id.arena_id != eb.arena_id || id.idx < 0 || id.idx >= eb.nodes.len {
		return errors.new_literal(err_invalid_expr, .invalid_input, 'invalid or foreign expr id')
	}
	return id.idx
}

fn (mut eb ExprBuilder) push_node(node ExprNode) !ExprId {
	if !eb.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized expr builder')
	}
	if eb.nodes.len >= eb.cfg.max_nodes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'expr max_nodes exceeded')
	}
	if node.depth > eb.cfg.max_depth {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'expr max_depth exceeded')
	}
	idx := eb.nodes.len
	eb.nodes << node
	return ExprId{
		arena_id: eb.arena_id
		idx:      idx
		valid:    true
	}
}

fn (mut eb ExprBuilder) intern_str(s string) !int {
	if eb.strings.len >= eb.strings.cap {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'expr string pool capacity exceeded')
	}
	idx := eb.strings.len
	eb.strings << s.clone()
	return idx
}

// col adds a column reference node to the builder.
pub fn (mut eb ExprBuilder) col(name string) !ExprId {
	if !eb.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized expr builder')
	}
	if name == '' {
		return errors.new_literal(err_invalid_expr, .invalid_input, 'column name cannot be empty')
	}
	if eb.nodes.len >= eb.cfg.max_nodes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'expr max_nodes exceeded')
	}
	sidx := eb.intern_str(name)!
	return eb.push_node(ExprNode{
		op:      .op_col
		str_idx: sidx
		depth:   1
	})
}

// lit adds a scalar literal node to the builder (rejecting ScalarKind.unset).
pub fn (mut eb ExprBuilder) lit(s Scalar) !ExprId {
	if !eb.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized expr builder')
	}
	if s.k == .unset {
		return errors.new_literal(err_invalid_expr, .invalid_input, 'scalar literal must not be unset')
	}
	if eb.nodes.len >= eb.cfg.max_nodes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'expr max_nodes exceeded')
	}
	if s.k == .string_val {
		sidx := eb.intern_str(s.str_v)!
		return eb.push_node(ExprNode{
			op:      .op_lit
			str_idx: sidx
			scalar:  Scalar{
				k: .string_val
			}
			depth:   1
		})
	}
	return eb.push_node(ExprNode{
		op:     .op_lit
		scalar: Scalar{
			k:      s.k
			bool_v: s.bool_v
			i32_v:  s.i32_v
			i64_v:  s.i64_v
			u64_v:  s.u64_v
			f32_v:  s.f32_v
			f64_v:  s.f64_v
		}
		depth:  1
	})
}

// lit_null adds a NULL literal node.
pub fn (mut eb ExprBuilder) lit_null() !ExprId {
	return eb.lit(scalar_null())
}

// lit_bool adds a bool literal node.
pub fn (mut eb ExprBuilder) lit_bool(v bool) !ExprId {
	return eb.lit(scalar_bool(v))
}

// lit_i32 adds an i32 literal node.
pub fn (mut eb ExprBuilder) lit_i32(v i32) !ExprId {
	return eb.lit(scalar_i32(v))
}

// lit_i64 adds an i64 literal node.
pub fn (mut eb ExprBuilder) lit_i64(v i64) !ExprId {
	return eb.lit(scalar_i64(v))
}

// lit_u64 adds a u64 literal node.
pub fn (mut eb ExprBuilder) lit_u64(v u64) !ExprId {
	return eb.lit(scalar_u64(v))
}

// lit_f32 adds an f32 literal node.
pub fn (mut eb ExprBuilder) lit_f32(v f32) !ExprId {
	return eb.lit(scalar_f32(v))
}

// lit_f64 adds an f64 literal node.
pub fn (mut eb ExprBuilder) lit_f64(v f64) !ExprId {
	return eb.lit(scalar_f64(v))
}

// lit_str adds a string literal node (copying bytes into the builder).
pub fn (mut eb ExprBuilder) lit_str(v string) !ExprId {
	return eb.lit(scalar_string(v))
}

fn (mut eb ExprBuilder) push_bin(op ExprOp, a ExprId, b ExprId) !ExprId {
	la := eb.check_id(a)!
	rb := eb.check_id(b)!
	da := eb.nodes[la].depth
	db := eb.nodes[rb].depth
	d := (if da > db { da } else { db }) + 1
	return eb.push_node(ExprNode{
		op:    op
		left:  la
		right: rb
		depth: d
	})
}

fn (mut eb ExprBuilder) push_un(op ExprOp, a ExprId) !ExprId {
	la := eb.check_id(a)!
	d := eb.nodes[la].depth + 1
	return eb.push_node(ExprNode{
		op:    op
		left:  la
		depth: d
	})
}

// eq adds an equality comparison node.
pub fn (mut eb ExprBuilder) eq(a ExprId, b ExprId) !ExprId {
	return eb.push_bin(.op_eq, a, b)
}

// ne adds an inequality comparison node.
pub fn (mut eb ExprBuilder) ne(a ExprId, b ExprId) !ExprId {
	return eb.push_bin(.op_ne, a, b)
}

// lt adds a less-than comparison node.
pub fn (mut eb ExprBuilder) lt(a ExprId, b ExprId) !ExprId {
	return eb.push_bin(.op_lt, a, b)
}

// le adds a less-than-or-equal comparison node.
pub fn (mut eb ExprBuilder) le(a ExprId, b ExprId) !ExprId {
	return eb.push_bin(.op_le, a, b)
}

// gt adds a greater-than comparison node.
pub fn (mut eb ExprBuilder) gt(a ExprId, b ExprId) !ExprId {
	return eb.push_bin(.op_gt, a, b)
}

// ge adds a greater-than-or-equal comparison node.
pub fn (mut eb ExprBuilder) ge(a ExprId, b ExprId) !ExprId {
	return eb.push_bin(.op_ge, a, b)
}

// and adds a Kleene 3-valued AND node.
pub fn (mut eb ExprBuilder) and(a ExprId, b ExprId) !ExprId {
	return eb.push_bin(.op_and, a, b)
}

// or_expr adds a Kleene 3-valued OR node.
pub fn (mut eb ExprBuilder) or_expr(a ExprId, b ExprId) !ExprId {
	return eb.push_bin(.op_or, a, b)
}

// not adds a Kleene 3-valued NOT node.
pub fn (mut eb ExprBuilder) not(a ExprId) !ExprId {
	return eb.push_un(.op_not, a)
}

// is_null adds an IS NULL predicate node.
pub fn (mut eb ExprBuilder) is_null(a ExprId) !ExprId {
	return eb.push_un(.op_is_null, a)
}

// is_not_null adds an IS NOT NULL predicate node.
pub fn (mut eb ExprBuilder) is_not_null(a ExprId) !ExprId {
	return eb.push_un(.op_is_not_null, a)
}

// add adds a checked addition node.
pub fn (mut eb ExprBuilder) add(a ExprId, b ExprId) !ExprId {
	return eb.push_bin(.op_add, a, b)
}

// sub adds a checked subtraction node.
pub fn (mut eb ExprBuilder) sub(a ExprId, b ExprId) !ExprId {
	return eb.push_bin(.op_sub, a, b)
}

// mul adds a checked multiplication node.
pub fn (mut eb ExprBuilder) mul(a ExprId, b ExprId) !ExprId {
	return eb.push_bin(.op_mul, a, b)
}

// div adds a checked division node.
pub fn (mut eb ExprBuilder) div(a ExprId, b ExprId) !ExprId {
	return eb.push_bin(.op_div, a, b)
}

// coalesce adds a COALESCE(a, b) node.
pub fn (mut eb ExprBuilder) coalesce(a ExprId, b ExprId) !ExprId {
	return eb.push_bin(.op_coalesce, a, b)
}

// cast adds an explicit type cast node.
pub fn (mut eb ExprBuilder) cast(a ExprId, target schema.FieldKind) !ExprId {
	if target == .unset {
		return errors.new_literal(err_invalid_expr, .invalid_input, 'cast target must not be unset')
	}
	la := eb.check_id(a)!
	d := eb.nodes[la].depth + 1
	return eb.push_node(ExprNode{
		op:        .op_cast
		left:      la
		depth:     d
		cast_kind: target
	})
}

fn copy_expr_subtree(src_nodes []ExprNode, src_strings []string, src_idx int, mut dst_nodes []ExprNode, mut dst_strings []string) int {
	n := src_nodes[src_idx]
	mut new_left := -1
	mut new_right := -1
	if n.left >= 0 {
		new_left = copy_expr_subtree(src_nodes, src_strings, n.left, mut dst_nodes, mut dst_strings)
	}
	if n.right >= 0 {
		new_right = copy_expr_subtree(src_nodes, src_strings, n.right, mut dst_nodes, mut dst_strings)
	}
	mut new_sidx := -1
	if n.str_idx >= 0 && n.str_idx < src_strings.len {
		new_sidx = dst_strings.len
		dst_strings << src_strings[n.str_idx].clone()
	}
	out_idx := dst_nodes.len
	dst_nodes << ExprNode{
		op:        n.op
		left:      new_left
		right:     new_right
		depth:     n.depth
		str_idx:   new_sidx
		scalar:    n.scalar
		cast_kind: n.cast_kind
	}
	return out_idx
}

fn count_expanded_capped(src_nodes []ExprNode, idx int, limit int) !(int, int) {
	if limit <= 0 {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'expanded expr exceeds max_nodes')
	}
	n := src_nodes[idx]
	mut nc := 1
	mut sc := if n.str_idx >= 0 { 1 } else { 0 }
	if n.left >= 0 {
		ln, ls := count_expanded_capped(src_nodes, n.left, limit - nc)!
		nc += ln
		sc += ls
	}
	if n.right >= 0 {
		rn, rs := count_expanded_capped(src_nodes, n.right, limit - nc)!
		nc += rn
		sc += rs
	}
	if nc > limit {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'expanded expr exceeds max_nodes')
	}
	return nc, sc
}

// build materializes an immutable owned Expr rooted at root.
pub fn (eb &ExprBuilder) build(root ExprId) !Expr {
	ridx := eb.check_id(root)!
	nc, sc := count_expanded_capped(eb.nodes, ridx, eb.cfg.max_nodes)!
	mut nodes := []ExprNode{cap: nc}
	mut strs := []string{cap: sc}
	mut ok := false
	defer {
		if !ok {
			if strs.cap > 0 {
				unsafe { strs.free() }
			}
			if nodes.cap > 0 {
				unsafe { nodes.free() }
			}
		}
	}
	new_root := copy_expr_subtree(eb.nodes, eb.strings, ridx, mut nodes, mut strs)
	ok = true
	return Expr{
		nodes:       nodes
		strings:     strs
		root:        new_root
		count:       nodes.len
		initialized: true
	}
}

// destroy releases all builder arena nodes and string pool entries idempotently.
pub fn (mut eb ExprBuilder) destroy() {
	if eb.strings.cap > 0 {
		unsafe { eb.strings.free() }
	}
	if eb.nodes.cap > 0 {
		unsafe { eb.nodes.free() }
	}
	eb = ExprBuilder{}
}

fn make_col_scalar_cmp(op ExprOp, field string, val Scalar) !Expr {
	if field == '' {
		return errors.new_literal(err_invalid_expr, .invalid_input, 'column name cannot be empty')
	}
	if val.k == .unset {
		return errors.new_literal(err_invalid_expr, .invalid_input, 'scalar must not be unset')
	}
	mut eb := alloc_slot[ExprBuilder]()!
	defer {
		eb.destroy()
		free_slot(eb)
	}
	unsafe {
		*eb = new_expr_builder(ExprBuilderConfig{ max_nodes: 4, max_depth: 3 })!
	}
	c := eb.col(field)!
	l := eb.lit(val)!
	root := eb.push_bin(op, c, l)!
	return eb.build(root)
}

// eq constructs a one-line `field == val` expression.
pub fn eq(field string, val Scalar) !Expr {
	return make_col_scalar_cmp(.op_eq, field, val)
}

// ne constructs a one-line `field != val` expression.
pub fn ne(field string, val Scalar) !Expr {
	return make_col_scalar_cmp(.op_ne, field, val)
}

// lt constructs a one-line `field < val` expression.
pub fn lt(field string, val Scalar) !Expr {
	return make_col_scalar_cmp(.op_lt, field, val)
}

// le constructs a one-line `field <= val` expression.
pub fn le(field string, val Scalar) !Expr {
	return make_col_scalar_cmp(.op_le, field, val)
}

// gt constructs a one-line `field > val` expression.
pub fn gt(field string, val Scalar) !Expr {
	return make_col_scalar_cmp(.op_gt, field, val)
}

// ge constructs a one-line `field >= val` expression.
pub fn ge(field string, val Scalar) !Expr {
	return make_col_scalar_cmp(.op_ge, field, val)
}

// is_null constructs a one-line `field IS NULL` expression.
pub fn is_null(field string) !Expr {
	if field == '' {
		return errors.new_literal(err_invalid_expr, .invalid_input, 'column name cannot be empty')
	}
	mut eb := alloc_slot[ExprBuilder]()!
	defer {
		eb.destroy()
		free_slot(eb)
	}
	unsafe {
		*eb = new_expr_builder(ExprBuilderConfig{ max_nodes: 4, max_depth: 3 })!
	}
	c := eb.col(field)!
	root := eb.is_null(c)!
	return eb.build(root)
}

// is_not_null constructs a one-line `field IS NOT NULL` expression.
pub fn is_not_null(field string) !Expr {
	if field == '' {
		return errors.new_literal(err_invalid_expr, .invalid_input, 'column name cannot be empty')
	}
	mut eb := alloc_slot[ExprBuilder]()!
	defer {
		eb.destroy()
		free_slot(eb)
	}
	unsafe {
		*eb = new_expr_builder(ExprBuilderConfig{ max_nodes: 4, max_depth: 3 })!
	}
	c := eb.col(field)!
	root := eb.is_not_null(c)!
	return eb.build(root)
}

// col_eq constructs a one-line `left == right` column-to-column equality expression.
pub fn col_eq(left string, right string) !Expr {
	if left == '' || right == '' {
		return errors.new_literal(err_invalid_expr, .invalid_input, 'column name cannot be empty')
	}
	mut eb := alloc_slot[ExprBuilder]()!
	defer {
		eb.destroy()
		free_slot(eb)
	}
	unsafe {
		*eb = new_expr_builder(ExprBuilderConfig{ max_nodes: 4, max_depth: 3 })!
	}
	l := eb.col(left)!
	r := eb.col(right)!
	root := eb.eq(l, r)!
	return eb.build(root)
}

fn combine_exprs(op ExprOp, a &Expr, b &Expr) !Expr {
	if a == unsafe { nil } || !a.is_valid() || b == unsafe { nil } || !b.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized expr')
	}
	total_nodes := a.nodes.len + b.nodes.len + 1
	total_strs := a.strings.len + b.strings.len
	mut nodes := []ExprNode{cap: total_nodes}
	mut strs := []string{cap: total_strs}
	mut ok := false
	defer {
		if !ok {
			if strs.cap > 0 {
				unsafe { strs.free() }
			}
			if nodes.cap > 0 {
				unsafe { nodes.free() }
			}
		}
	}
	la := copy_expr_subtree(a.nodes, a.strings, a.root, mut nodes, mut strs)
	rb := copy_expr_subtree(b.nodes, b.strings, b.root, mut nodes, mut strs)
	da := nodes[la].depth
	db := nodes[rb].depth
	new_root := nodes.len
	nodes << ExprNode{
		op:    op
		left:  la
		right: rb
		depth: (if da > db { da } else { db }) + 1
	}
	ok = true
	return Expr{
		nodes:       nodes
		strings:     strs
		root:        new_root
		count:       nodes.len
		initialized: true
	}
}

// and_exprs combines two owned expressions with Kleene AND.
pub fn and_exprs(a &Expr, b &Expr) !Expr {
	return combine_exprs(.op_and, a, b)
}

// or_exprs combines two owned expressions with Kleene OR.
pub fn or_exprs(a &Expr, b &Expr) !Expr {
	return combine_exprs(.op_or, a, b)
}

// not_expr negates an owned expression with Kleene NOT.
pub fn not_expr(a &Expr) !Expr {
	if a == unsafe { nil } || !a.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized expr')
	}
	mut nodes := []ExprNode{cap: a.nodes.len + 1}
	mut strs := []string{cap: a.strings.len}
	mut ok := false
	defer {
		if !ok {
			if strs.cap > 0 {
				unsafe { strs.free() }
			}
			if nodes.cap > 0 {
				unsafe { nodes.free() }
			}
		}
	}
	la := copy_expr_subtree(a.nodes, a.strings, a.root, mut nodes, mut strs)
	d := nodes[la].depth + 1
	new_root := nodes.len
	nodes << ExprNode{
		op:    .op_not
		left:  la
		depth: d
	}
	ok = true
	return Expr{
		nodes:       nodes
		strings:     strs
		root:        new_root
		count:       nodes.len
		initialized: true
	}
}

// is_valid reports whether e is initialized.
pub fn (e &Expr) is_valid() bool {
	return e != unsafe { nil } && e.initialized && e.root >= 0 && e.root < e.nodes.len
}

// node_count returns the number of AST nodes in e.
pub fn (e &Expr) node_count() int {
	return if e.is_valid() { e.count } else { 0 }
}

fn scalar_kind_to_field_kind(k ScalarKind) schema.FieldKind {
	return match k {
		.null_val { .unset }
		.bool_val { .bool_t }
		.i32_val { .i32_t }
		.i64_val { .i64_t }
		.u64_val { .u64_t }
		.f32_val { .f32_t }
		.f64_val { .f64_t }
		.string_val { .string_t }
		.unset { .unset }
	}
}

fn is_cast_supported(src schema.FieldKind, dst schema.FieldKind) bool {
	if dst == .unset {
		return false
	}
	if src == .unset || src == dst {
		return true
	}
	return match src {
		.i32_t { dst in [.i64_t, .f64_t] }
		.i64_t { dst in [.i32_t, .f64_t, .u64_t] }
		.u64_t { dst in [.i64_t, .f64_t] }
		.f32_t { dst == .f64_t }
		.f64_t { dst in [.i32_t, .i64_t, .f32_t] }
		else { false }
	}
}

fn validate_expr_node(e &Expr, idx int, s &schema.Schema) !schema.FieldKind {
	n := e.nodes[idx]
	match n.op {
		.op_col {
			fv := s.field(e.strings[n.str_idx]) or {
				return errors.new_literal(err_column_not_found, .not_found, 'column not found in schema')
			}
			if fv.kind !in [.bool_t, .i32_t, .i64_t, .u64_t, .f32_t, .f64_t, .string_t] {
				return errors.new_literal(err_type_mismatch, .invalid_input, 'unsupported column kind in expr')
			}
			return fv.kind
		}
		.op_lit {
			if n.scalar.k == .unset {
				return errors.new_literal(err_invalid_expr, .invalid_input, 'unset scalar in expr')
			}
			return scalar_kind_to_field_kind(n.scalar.k)
		}
		.op_is_null, .op_is_not_null {
			_ = validate_expr_node(e, n.left, s)!
			return .bool_t
		}
		.op_not {
			lk := validate_expr_node(e, n.left, s)!
			if lk != .unset && lk != .bool_t {
				return errors.new_literal(err_type_mismatch, .invalid_input, 'NOT requires bool operand')
			}
			return .bool_t
		}
		.op_and, .op_or {
			lk := validate_expr_node(e, n.left, s)!
			rk := validate_expr_node(e, n.right, s)!
			if (lk != .unset && lk != .bool_t) || (rk != .unset && rk != .bool_t) {
				return errors.new_literal(err_type_mismatch, .invalid_input, 'AND/OR require bool operands')
			}
			return .bool_t
		}
		.op_eq, .op_ne, .op_lt, .op_le, .op_gt, .op_ge {
			lk := validate_expr_node(e, n.left, s)!
			rk := validate_expr_node(e, n.right, s)!
			if lk != .unset && rk != .unset && lk != rk {
				return errors.new_literal(err_type_mismatch, .invalid_input, 'comparison operand types must match')
			}
			return .bool_t
		}
		.op_add, .op_sub, .op_mul, .op_div {
			lk := validate_expr_node(e, n.left, s)!
			rk := validate_expr_node(e, n.right, s)!
			if lk != .unset && rk != .unset && lk != rk {
				return errors.new_literal(err_type_mismatch, .invalid_input, 'arithmetic operand types must match')
			}
			eff := if lk != .unset { lk } else { rk }
			if eff != .unset && !field_kind_is_numeric(eff) {
				return errors.new_literal(err_type_mismatch, .invalid_input, 'arithmetic requires numeric operands')
			}
			return eff
		}
		.op_coalesce {
			lk := validate_expr_node(e, n.left, s)!
			rk := validate_expr_node(e, n.right, s)!
			if lk != .unset && rk != .unset && lk != rk {
				return errors.new_literal(err_type_mismatch, .invalid_input, 'coalesce operand types must match')
			}
			return if lk != .unset { lk } else { rk }
		}
		.op_cast {
			sk := validate_expr_node(e, n.left, s)!
			if !is_cast_supported(sk, n.cast_kind) {
				return errors.new_literal(err_type_mismatch, .invalid_input, 'unsupported cast conversion')
			}
			return n.cast_kind
		}
	}
}

// validate_against statically validates all column references and operand types against s.
pub fn (e &Expr) validate_against(s &schema.Schema) !schema.FieldKind {
	if !e.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized expr')
	}
	if s == unsafe { nil } || !s.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'invalid schema')
	}
	return validate_expr_node(e, e.root, s)
}

fn format_expr_node(e &Expr, idx int, mut buf QueryStrBuf) {
	n := e.nodes[idx]
	match n.op {
		.op_col {
			buf.append_str(e.strings[n.str_idx])
		}
		.op_lit {
			match n.scalar.k {
				.null_val {
					buf.append_str('NULL')
				}
				.bool_val {
					buf.append_str(if n.scalar.bool_v { 'true' } else { 'false' })
				}
				.i32_val {
					buf.append_i64(i64(n.scalar.i32_v))
				}
				.i64_val {
					buf.append_i64(n.scalar.i64_v)
				}
				.u64_val {
					buf.append_u64(n.scalar.u64_v)
				}
				.f32_val {
					buf.append_f64(f64(n.scalar.f32_v))
				}
				.f64_val {
					buf.append_f64(n.scalar.f64_v)
				}
				.string_val {
					buf.append_str("'")
					buf.append_str(e.strings[n.str_idx])
					buf.append_str("'")
				}
				.unset {
					buf.append_str('<unset>')
				}
			}
		}
		.op_is_null {
			buf.append_str('(')
			format_expr_node(e, n.left, mut buf)
			buf.append_str(' IS NULL)')
		}
		.op_is_not_null {
			buf.append_str('(')
			format_expr_node(e, n.left, mut buf)
			buf.append_str(' IS NOT NULL)')
		}
		.op_not {
			buf.append_str('(NOT ')
			format_expr_node(e, n.left, mut buf)
			buf.append_str(')')
		}
		.op_cast {
			buf.append_str('CAST(')
			format_expr_node(e, n.left, mut buf)
			buf.append_str(' AS ')
			buf.append_str(n.cast_kind.str())
			buf.append_str(')')
		}
		.op_coalesce {
			buf.append_str('COALESCE(')
			format_expr_node(e, n.left, mut buf)
			buf.append_str(', ')
			format_expr_node(e, n.right, mut buf)
			buf.append_str(')')
		}
		else {
			op_str := match n.op {
				.op_eq { ' == ' }
				.op_ne { ' != ' }
				.op_lt { ' < ' }
				.op_le { ' <= ' }
				.op_gt { ' > ' }
				.op_ge { ' >= ' }
				.op_and { ' AND ' }
				.op_or { ' OR ' }
				.op_add { ' + ' }
				.op_sub { ' - ' }
				.op_mul { ' * ' }
				.op_div { ' / ' }
				else { ' ? ' }
			}
			buf.append_str('(')
			format_expr_node(e, n.left, mut buf)
			buf.append_str(op_str)
			format_expr_node(e, n.right, mut buf)
			buf.append_str(')')
		}
	}
}

// format renders e as a deterministic human-readable expression string.
pub fn (e &Expr) format() !string {
	if !e.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized expr')
	}
	mut buf := alloc_slot[QueryStrBuf]()!
	unsafe {
		*buf = new_query_str_buf(64)
	}
	format_expr_node(e, e.root, mut buf)
	res := buf.to_string_and_destroy()
	free_slot(buf)
	return res
}

// clone creates an independent deep copy of e.
pub fn (e &Expr) clone() !Expr {
	if !e.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized expr')
	}
	mut nodes := []ExprNode{cap: e.nodes.len}
	mut strs := []string{cap: e.strings.len}
	mut ok := false
	defer {
		if !ok {
			if strs.cap > 0 {
				unsafe { strs.free() }
			}
			if nodes.cap > 0 {
				unsafe { nodes.free() }
			}
		}
	}
	new_root := copy_expr_subtree(e.nodes, e.strings, e.root, mut nodes, mut strs)
	ok = true
	return Expr{
		nodes:       nodes
		strings:     strs
		root:        new_root
		count:       nodes.len
		initialized: true
	}
}

// EvalColumnResult holds the vectorized evaluation result of an Expr on a Batch.
// Single owner; call destroy() idempotently under -gc none.
pub struct EvalColumnResult {
mut:
	batch       columnar.Batch
	initialized bool
}

// as_batch returns a shared slice handle to the 1-column evaluation result Batch.
pub fn (r &EvalColumnResult) as_batch() !columnar.Batch {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized eval result')
	}
	return r.batch.slice(0, r.batch.row_count())
}

// destroy releases the evaluated column batch idempotently.
pub fn (mut r EvalColumnResult) destroy() {
	r.batch.destroy()
	r.initialized = false
}

struct EvalVal {
	is_null   bool
	kind      schema.FieldKind
	bool_v    bool
	i32_v     i32
	i64_v     i64
	u64_v     u64
	f32_v     f32
	f64_v     f64
	has_slice bool
	slice_v   columnar.TextSlice
	lit_str   string
}

fn eval_val_text_cmp(a EvalVal, b EvalVal) int {
	a_ptr := if a.has_slice {
		unsafe { &u8(0) } // handled below
	} else {
		a.lit_str.str
	}
	_ = a_ptr
	a_len := if a.has_slice { a.slice_v.len() } else { a.lit_str.len }
	b_len := if b.has_slice { b.slice_v.len() } else { b.lit_str.len }
	min_len := if a_len < b_len { a_len } else { b_len }
	for i := 0; i < min_len; i++ {
		ca := if a.has_slice { a.slice_v.byte_at(i) or { u8(0) } } else { a.lit_str[i] }
		cb := if b.has_slice { b.slice_v.byte_at(i) or { u8(0) } } else { b.lit_str[i] }
		if ca < cb {
			return -1
		}
		if ca > cb {
			return 1
		}
	}
	if a_len < b_len {
		return -1
	}
	if a_len > b_len {
		return 1
	}
	return 0
}

fn eval_cmp_vals(op ExprOp, l EvalVal, r EvalVal, sem PlanSemantics) !EvalVal {
	if l.is_null || r.is_null {
		return EvalVal{ is_null: true, kind: .bool_t }
	}
	eff := if l.kind != .unset { l.kind } else { r.kind }
	mut res := false
	match eff {
		.bool_t {
			res = match op {
				.op_eq { l.bool_v == r.bool_v }
				.op_ne { l.bool_v != r.bool_v }
				.op_lt { !l.bool_v && r.bool_v }
				.op_le { !l.bool_v || r.bool_v }
				.op_gt { l.bool_v && !r.bool_v }
				.op_ge { l.bool_v || !r.bool_v }
				else { false }
			}
		}
		.i32_t {
			res = match op {
				.op_eq { l.i32_v == r.i32_v }
				.op_ne { l.i32_v != r.i32_v }
				.op_lt { l.i32_v < r.i32_v }
				.op_le { l.i32_v <= r.i32_v }
				.op_gt { l.i32_v > r.i32_v }
				.op_ge { l.i32_v >= r.i32_v }
				else { false }
			}
		}
		.i64_t {
			res = match op {
				.op_eq { l.i64_v == r.i64_v }
				.op_ne { l.i64_v != r.i64_v }
				.op_lt { l.i64_v < r.i64_v }
				.op_le { l.i64_v <= r.i64_v }
				.op_gt { l.i64_v > r.i64_v }
				.op_ge { l.i64_v >= r.i64_v }
				else { false }
			}
		}
		.u64_t {
			res = match op {
				.op_eq { l.u64_v == r.u64_v }
				.op_ne { l.u64_v != r.u64_v }
				.op_lt { l.u64_v < r.u64_v }
				.op_le { l.u64_v <= r.u64_v }
				.op_gt { l.u64_v > r.u64_v }
				.op_ge { l.u64_v >= r.u64_v }
				else { false }
			}
		}
		.f32_t, .f64_t {
			la := if eff == .f32_t { f64(l.f32_v) } else { l.f64_v }
			rb := if eff == .f32_t { f64(r.f32_v) } else { r.f64_v }
			if sem.nan_policy == .total_order_nan_greatest {
				c := compare_f64_total(la, rb)
				res = match op {
					.op_eq { c == 0 }
					.op_ne { c != 0 }
					.op_lt { c < 0 }
					.op_le { c <= 0 }
					.op_gt { c > 0 }
					.op_ge { c >= 0 }
					else { false }
				}
			} else {
				// .ieee_754 or .reject_nan (already validated finite)
				res = match op {
					.op_eq { la == rb }
					.op_ne { la != rb }
					.op_lt { la < rb }
					.op_le { la <= rb }
					.op_gt { la > rb }
					.op_ge { la >= rb }
					else { false }
				}
			}
		}
		.string_t {
			c := eval_val_text_cmp(l, r)
			res = match op {
				.op_eq { c == 0 }
				.op_ne { c != 0 }
				.op_lt { c < 0 }
				.op_le { c <= 0 }
				.op_gt { c > 0 }
				.op_ge { c >= 0 }
				else { false }
			}
		}
		else {
			return errors.new_literal(err_type_mismatch, .invalid_input, 'unsupported comparison type')
		}
	}
	return EvalVal{ kind: .bool_t, bool_v: res }
}

fn eval_arith_vals(op ExprOp, l EvalVal, r EvalVal, sem PlanSemantics) !EvalVal {
	eff := if l.kind != .unset { l.kind } else { r.kind }
	if l.is_null || r.is_null {
		return EvalVal{ is_null: true, kind: eff }
	}
	match eff {
		.i32_t {
			v := match op {
				.op_add { checked_add_i32(l.i32_v, r.i32_v)! }
				.op_sub { checked_sub_i32(l.i32_v, r.i32_v)! }
				.op_mul { checked_mul_i32(l.i32_v, r.i32_v)! }
				.op_div { checked_div_i32(l.i32_v, r.i32_v)! }
				else { i32(0) }
			}
			return EvalVal{ kind: .i32_t, i32_v: v }
		}
		.i64_t {
			v := match op {
				.op_add { checked_add_i64(l.i64_v, r.i64_v)! }
				.op_sub { checked_sub_i64(l.i64_v, r.i64_v)! }
				.op_mul { checked_mul_i64(l.i64_v, r.i64_v)! }
				.op_div { checked_div_i64(l.i64_v, r.i64_v)! }
				else { i64(0) }
			}
			return EvalVal{ kind: .i64_t, i64_v: v }
		}
		.u64_t {
			v := match op {
				.op_add { checked_add_u64(l.u64_v, r.u64_v)! }
				.op_sub { checked_sub_u64(l.u64_v, r.u64_v)! }
				.op_mul { checked_mul_u64(l.u64_v, r.u64_v)! }
				.op_div { checked_div_u64(l.u64_v, r.u64_v)! }
				else { u64(0) }
			}
			return EvalVal{ kind: .u64_t, u64_v: v }
		}
		.f32_t {
			if op == .op_div && r.f32_v == 0.0 && sem.nan_policy == .reject_nan {
				return errors.new_literal(err_division_by_zero, .invalid_input, 'float division by zero')
			}
			v := match op {
				.op_add { l.f32_v + r.f32_v }
				.op_sub { l.f32_v - r.f32_v }
				.op_mul { l.f32_v * r.f32_v }
				.op_div { l.f32_v / r.f32_v }
				else { f32(0) }
			}
			if sem.nan_policy == .reject_nan && !is_finite_f32(v) {
				return errors.new_literal(err_non_finite, .invalid_input, 'non-finite f32 arithmetic result')
			}
			return EvalVal{ kind: .f32_t, f32_v: v }
		}
		.f64_t {
			if op == .op_div && r.f64_v == 0.0 && sem.nan_policy == .reject_nan {
				return errors.new_literal(err_division_by_zero, .invalid_input, 'float division by zero')
			}
			v := match op {
				.op_add { l.f64_v + r.f64_v }
				.op_sub { l.f64_v - r.f64_v }
				.op_mul { l.f64_v * r.f64_v }
				.op_div { l.f64_v / r.f64_v }
				else { f64(0) }
			}
			if sem.nan_policy == .reject_nan && !is_finite_f64(v) {
				return errors.new_literal(err_non_finite, .invalid_input, 'non-finite f64 arithmetic result')
			}
			return EvalVal{ kind: .f64_t, f64_v: v }
		}
		else {
			return errors.new_literal(err_type_mismatch, .invalid_input, 'non-numeric arithmetic')
		}
	}
}

fn eval_cast_val(sv EvalVal, target schema.FieldKind, sem PlanSemantics) !EvalVal {
	if sv.is_null {
		return EvalVal{ is_null: true, kind: target }
	}
	if sv.kind == target {
		return sv
	}
	match sv.kind {
		.i32_t {
			match target {
				.i64_t { return EvalVal{ kind: .i64_t, i64_v: i64(sv.i32_v) } }
				.f64_t { return EvalVal{ kind: .f64_t, f64_v: f64(sv.i32_v) } }
				else {}
			}
		}
		.i64_t {
			match target {
				.i32_t {
					if sv.i64_v < i64(min_i32) || sv.i64_v > i64(max_i32) {
						return errors.new_literal(err_overflow, .invalid_input, 'i64 to i32 cast overflow')
					}
					return EvalVal{ kind: .i32_t, i32_v: i32(sv.i64_v) }
				}
				.f64_t { return EvalVal{ kind: .f64_t, f64_v: f64(sv.i64_v) } }
				.u64_t {
					if sv.i64_v < 0 {
						return errors.new_literal(err_overflow, .invalid_input, 'negative i64 to u64 cast')
					}
					return EvalVal{ kind: .u64_t, u64_v: u64(sv.i64_v) }
				}
				else {}
			}
		}
		.u64_t {
			match target {
				.i64_t {
					if sv.u64_v > u64(max_i64) {
						return errors.new_literal(err_overflow, .invalid_input, 'u64 to i64 cast overflow')
					}
					return EvalVal{ kind: .i64_t, i64_v: i64(sv.u64_v) }
				}
				.f64_t { return EvalVal{ kind: .f64_t, f64_v: f64(sv.u64_v) } }
				else {}
			}
		}
		.f32_t {
			if target == .f64_t {
				return EvalVal{ kind: .f64_t, f64_v: f64(sv.f32_v) }
			}
		}
		.f64_t {
			match target {
				.i64_t {
					if !is_finite_f64(sv.f64_v) {
						return errors.new_literal(err_non_finite, .invalid_input, 'non-finite f64 cast to i64')
					}
					if sv.f64_v < -9223372036854775808.0 || sv.f64_v >= 9223372036854775808.0 {
						return errors.new_literal(err_overflow, .invalid_input, 'f64 to i64 cast overflow')
					}
					return EvalVal{ kind: .i64_t, i64_v: i64(sv.f64_v) }
				}
				.i32_t {
					if !is_finite_f64(sv.f64_v) {
						return errors.new_literal(err_non_finite, .invalid_input, 'non-finite f64 cast to i32')
					}
					if sv.f64_v < f64(min_i32) || sv.f64_v > f64(max_i32) {
						return errors.new_literal(err_overflow, .invalid_input, 'f64 to i32 cast overflow')
					}
					return EvalVal{ kind: .i32_t, i32_v: i32(sv.f64_v) }
				}
				.f32_t {
					v32 := f32(sv.f64_v)
					if sem.nan_policy == .reject_nan && !is_finite_f32(v32) {
						return errors.new_literal(err_non_finite, .invalid_input, 'non-finite f64 cast to f32')
					}
					return EvalVal{ kind: .f32_t, f32_v: v32 }
				}
				else {}
			}
		}
		else {}
	}
	return errors.new_literal(err_type_mismatch, .invalid_input, 'unsupported cast conversion')
}

struct EvalColEntry {
mut:
	resolved bool
	kind     schema.FieldKind
	col_bool columnar.BoolColumnView
	col_i32  columnar.ColumnView[i32]
	col_i64  columnar.ColumnView[i64]
	col_u64  columnar.ColumnView[u64]
	col_f32  columnar.ColumnView[f32]
	col_f64  columnar.ColumnView[f64]
	col_str  columnar.StringColumnView
}

fn eval_read_cached_col(cv &EvalColEntry, row int, sem PlanSemantics) !EvalVal {
	match cv.kind {
		.bool_t {
			v, ok := cv.col_bool.at(row)!
			if !ok {
				return EvalVal{ is_null: true, kind: .bool_t }
			}
			return EvalVal{ kind: .bool_t, bool_v: v }
		}
		.i32_t {
			v, ok := cv.col_i32.at(row)!
			if !ok {
				return EvalVal{ is_null: true, kind: .i32_t }
			}
			return EvalVal{ kind: .i32_t, i32_v: v }
		}
		.i64_t {
			v, ok := cv.col_i64.at(row)!
			if !ok {
				return EvalVal{ is_null: true, kind: .i64_t }
			}
			return EvalVal{ kind: .i64_t, i64_v: v }
		}
		.u64_t {
			v, ok := cv.col_u64.at(row)!
			if !ok {
				return EvalVal{ is_null: true, kind: .u64_t }
			}
			return EvalVal{ kind: .u64_t, u64_v: v }
		}
		.f32_t {
			v, ok := cv.col_f32.at(row)!
			if !ok {
				return EvalVal{ is_null: true, kind: .f32_t }
			}
			if sem.nan_policy == .reject_nan && !is_finite_f32(v) {
				return errors.new_literal(err_non_finite, .invalid_input, 'non-finite f32 under reject_nan')
			}
			return EvalVal{ kind: .f32_t, f32_v: v }
		}
		.f64_t {
			v, ok := cv.col_f64.at(row)!
			if !ok {
				return EvalVal{ is_null: true, kind: .f64_t }
			}
			if sem.nan_policy == .reject_nan && !is_finite_f64(v) {
				return errors.new_literal(err_non_finite, .invalid_input, 'non-finite f64 under reject_nan')
			}
			return EvalVal{ kind: .f64_t, f64_v: v }
		}
		.string_t {
			v, ok := cv.col_str.at(row)!
			if !ok {
				return EvalVal{ is_null: true, kind: .string_t }
			}
			return EvalVal{ kind: .string_t, has_slice: true, slice_v: v }
		}
		else {
			return errors.new_literal(err_type_mismatch, .invalid_input, 'unsupported column kind in expr')
		}
	}
}

fn eval_expr_node(e &Expr, idx int, node_col_idx []int, col_views []EvalColEntry, row int, sem PlanSemantics) !EvalVal {
	n := e.nodes[idx]
	match n.op {
		.op_col {
			cidx := node_col_idx[idx]
			if cidx < 0 || cidx >= col_views.len {
				return errors.new_literal(err_column_not_found, .not_found, 'column not found')
			}
			return eval_read_cached_col(&col_views[cidx], row, sem)
		}
		.op_lit {
			match n.scalar.k {
				.null_val { return EvalVal{ is_null: true, kind: .unset } }
				.bool_val { return EvalVal{ kind: .bool_t, bool_v: n.scalar.bool_v } }
				.i32_val { return EvalVal{ kind: .i32_t, i32_v: n.scalar.i32_v } }
				.i64_val { return EvalVal{ kind: .i64_t, i64_v: n.scalar.i64_v } }
				.u64_val { return EvalVal{ kind: .u64_t, u64_v: n.scalar.u64_v } }
				.f32_val {
					if sem.nan_policy == .reject_nan && !is_finite_f32(n.scalar.f32_v) {
						return errors.new_literal(err_non_finite, .invalid_input, 'non-finite f32 literal under reject_nan')
					}
					return EvalVal{ kind: .f32_t, f32_v: n.scalar.f32_v }
				}
				.f64_val {
					if sem.nan_policy == .reject_nan && !is_finite_f64(n.scalar.f64_v) {
						return errors.new_literal(err_non_finite, .invalid_input, 'non-finite f64 literal under reject_nan')
					}
					return EvalVal{ kind: .f64_t, f64_v: n.scalar.f64_v }
				}
				.string_val {
					return EvalVal{ kind: .string_t, has_slice: false, lit_str: e.strings[n.str_idx] }
				}
				.unset {
					return errors.new_literal(err_invalid_expr, .invalid_input, 'unset scalar in expr')
				}
			}
		}
		.op_is_null {
			v := eval_expr_node(e, n.left, node_col_idx, col_views, row, sem)!
			return EvalVal{ kind: .bool_t, bool_v: v.is_null }
		}
		.op_is_not_null {
			v := eval_expr_node(e, n.left, node_col_idx, col_views, row, sem)!
			return EvalVal{ kind: .bool_t, bool_v: !v.is_null }
		}
		.op_not {
			v := eval_expr_node(e, n.left, node_col_idx, col_views, row, sem)!
			if v.is_null {
				return EvalVal{ is_null: true, kind: .bool_t }
			}
			return EvalVal{ kind: .bool_t, bool_v: !v.bool_v }
		}
		.op_and {
			lv := eval_expr_node(e, n.left, node_col_idx, col_views, row, sem)!
			if !lv.is_null && !lv.bool_v {
				return EvalVal{ kind: .bool_t, bool_v: false }
			}
			rv := eval_expr_node(e, n.right, node_col_idx, col_views, row, sem)!
			if !rv.is_null && !rv.bool_v {
				return EvalVal{ kind: .bool_t, bool_v: false }
			}
			if lv.is_null || rv.is_null {
				return EvalVal{ is_null: true, kind: .bool_t }
			}
			return EvalVal{ kind: .bool_t, bool_v: true }
		}
		.op_or {
			lv := eval_expr_node(e, n.left, node_col_idx, col_views, row, sem)!
			if !lv.is_null && lv.bool_v {
				return EvalVal{ kind: .bool_t, bool_v: true }
			}
			rv := eval_expr_node(e, n.right, node_col_idx, col_views, row, sem)!
			if !rv.is_null && rv.bool_v {
				return EvalVal{ kind: .bool_t, bool_v: true }
			}
			if lv.is_null || rv.is_null {
				return EvalVal{ is_null: true, kind: .bool_t }
			}
			return EvalVal{ kind: .bool_t, bool_v: false }
		}
		.op_eq, .op_ne, .op_lt, .op_le, .op_gt, .op_ge {
			lv := eval_expr_node(e, n.left, node_col_idx, col_views, row, sem)!
			rv := eval_expr_node(e, n.right, node_col_idx, col_views, row, sem)!
			return eval_cmp_vals(n.op, lv, rv, sem)
		}
		.op_add, .op_sub, .op_mul, .op_div {
			lv := eval_expr_node(e, n.left, node_col_idx, col_views, row, sem)!
			rv := eval_expr_node(e, n.right, node_col_idx, col_views, row, sem)!
			return eval_arith_vals(n.op, lv, rv, sem)
		}
		.op_coalesce {
			lv := eval_expr_node(e, n.left, node_col_idx, col_views, row, sem)!
			if !lv.is_null {
				return lv
			}
			return eval_expr_node(e, n.right, node_col_idx, col_views, row, sem)
		}
		.op_cast {
			sv := eval_expr_node(e, n.left, node_col_idx, col_views, row, sem)!
			return eval_cast_val(sv, n.cast_kind, sem)
		}
	}
}

fn append_eval_val(mut bb columnar.BatchBuilder, v EvalVal) ! {
	if v.is_null {
		bb.append_null(0)!
		return
	}
	match v.kind {
		.bool_t { bb.append_bool(0, v.bool_v)! }
		.i32_t { bb.append_i32(0, v.i32_v)! }
		.i64_t { bb.append_i64(0, v.i64_v)! }
		.u64_t { bb.append_u64(0, v.u64_v)! }
		.f32_t { bb.append_f32(0, v.f32_v)! }
		.f64_t { bb.append_f64(0, v.f64_v)! }
		.string_t {
			if v.has_slice {
				s := v.slice_v.clone_string()!
				defer {
					if s.len > 0 {
						unsafe { s.free() }
					}
				}
				bb.append_string(0, s)!
			} else {
				bb.append_string(0, v.lit_str)!
			}
		}
		else {
			return errors.new_literal(err_type_mismatch, .invalid_input, 'unsupported eval result kind')
		}
	}
}

fn eval_expr_active(expr &Expr, batch &columnar.Batch, semantics PlanSemantics, active []bool) !columnar.Batch {
	semantics.validate()!
	if expr == unsafe { nil } || !expr.is_valid() || batch == unsafe { nil } || !batch.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized expr or batch')
	}
	mut bs := alloc_slot[schema.Schema]()!
	defer {
		bs.destroy()
		free_slot(bs)
	}
	unsafe {
		*bs = batch.clone_schema()!
	}
	mut rk := expr.validate_against(bs)!
	if rk == .unset {
		rk = .bool_t
	}
	nrows := batch.row_count()
	has_mask := active.len == nrows
	root_op := expr.nodes[expr.root].op
	req := if !has_mask && (root_op == .op_is_null || root_op == .op_is_not_null) {
		schema.FieldRequirement.required
	} else {
		schema.FieldRequirement.optional
	}
	specs := [
		schema.FieldSpec{
			id:          1
			name:        '_expr'
			kind:        rk
			requirement: req
		},
	]
	defer {
		unsafe { specs.free() }
	}
	mut out_s := alloc_slot[schema.Schema]()!
	defer {
		out_s.destroy()
		free_slot(out_s)
	}
	unsafe {
		*out_s = derive_sequential_schema('_expr_batch', specs)!
	}
	max_r := if nrows > 0 { nrows } else { 1 }
	mut max_sbytes := int(64)
	if rk == .string_t {
		mut sum_b := u64(64)
		for i in 0 .. batch.column_count() {
			fv := batch.field_at(i) or { continue }
			if fv.kind == .string_t {
				sum_b += batch.size_bytes()
				break
			}
		}
		for i in 0 .. expr.strings.len {
			sum_b += u64(expr.strings[i].len) * u64(max_r)
		}
		if sum_b > u64(max_i32) {
			max_sbytes = max_i32
		} else if sum_b > 64 {
			max_sbytes = int(sum_b)
		}
	}
	mut bb := alloc_slot[columnar.BatchBuilder]()!
	defer {
		bb.destroy()
		free_slot(bb)
	}
	unsafe {
		*bb = columnar.new_batch_builder(out_s, columnar.BatchConfig{
			max_rows:         max_r
			max_string_bytes: max_sbytes
			nan_policy:       .allow_nan
		})!
	}
	mut node_col_idx := []int{len: expr.nodes.len, init: -1}
	mut col_views := []EvalColEntry{len: batch.column_count()}
	defer {
		if node_col_idx.cap > 0 {
			unsafe { node_col_idx.free() }
		}
		if col_views.cap > 0 {
			unsafe { col_views.free() }
		}
	}
	for ni in 0 .. expr.nodes.len {
		if expr.nodes[ni].op == .op_col {
			cidx := batch.column_index(expr.strings[expr.nodes[ni].str_idx]) or {
				return errors.new_literal(err_column_not_found, .not_found, 'column not found')
			}
			node_col_idx[ni] = cidx
			if !col_views[cidx].resolved {
				fv := batch.field_at(cidx) or {
					errors.destroy_error(err)
					return errors.new_literal(err_column_not_found, .not_found, 'field lookup failed')
				}
				col_views[cidx].kind = fv.kind
				match fv.kind {
					.bool_t { col_views[cidx].col_bool = batch.bool_column_at(cidx)! }
					.i32_t { col_views[cidx].col_i32 = batch.column_at[i32](cidx)! }
					.i64_t { col_views[cidx].col_i64 = batch.column_at[i64](cidx)! }
					.u64_t { col_views[cidx].col_u64 = batch.column_at[u64](cidx)! }
					.f32_t { col_views[cidx].col_f32 = batch.column_at[f32](cidx)! }
					.f64_t { col_views[cidx].col_f64 = batch.column_at[f64](cidx)! }
					.string_t { col_views[cidx].col_str = batch.string_column_at(cidx)! }
					else {
						return errors.new_literal(err_type_mismatch, .invalid_input, 'unsupported column kind in expr')
					}
				}
				col_views[cidx].resolved = true
			}
		}
	}
	for r := 0; r < nrows; r++ {
		if has_mask && !active[r] {
			bb.append_null(0)!
			continue
		}
		v := eval_expr_node(expr, expr.root, node_col_idx, col_views, r, semantics)!
		append_eval_val(mut bb, v)!
	}
	return bb.finish()
}

// eval_expr evaluates expr row-by-row over batch under explicit PlanSemantics,
// returning a 1-column columnar.Batch (column name "_expr") preserving Kleene
// 3-valued NULL semantics, NaNComparePolicy, and checked overflow/div-by-zero.
pub fn eval_expr(expr &Expr, batch &columnar.Batch, semantics PlanSemantics) !columnar.Batch {
	empty_mask := []bool{}
	return eval_expr_active(expr, batch, semantics, empty_mask)
}

// --- Module-internal optimizer helpers ---

fn expr_node_is_fallible(e &Expr, idx int, sem PlanSemantics) bool {
	n := e.nodes[idx]
	match n.op {
		.op_div, .op_cast, .op_add, .op_sub, .op_mul {
			return true
		}
		.op_eq, .op_ne, .op_lt, .op_le, .op_gt, .op_ge {
			if sem.nan_policy == .reject_nan {
				return true
			}
		}
		.op_lit {
			if sem.nan_policy == .reject_nan {
				if n.scalar.k == .f32_val && !is_finite_f32(n.scalar.f32_v) {
					return true
				}
				if n.scalar.k == .f64_val && !is_finite_f64(n.scalar.f64_v) {
					return true
				}
			}
		}
		.op_col {
			if sem.nan_policy == .reject_nan {
				return true
			}
		}
		else {}
	}
	if n.left >= 0 && expr_node_is_fallible(e, n.left, sem) {
		return true
	}
	if n.right >= 0 && expr_node_is_fallible(e, n.right, sem) {
		return true
	}
	return false
}

fn expr_is_fallible(e &Expr, sem PlanSemantics) bool {
	if !e.is_valid() {
		return true
	}
	return expr_node_is_fallible(e, e.root, sem)
}

fn expr_collect_cols_node(e &Expr, idx int, mut out []string) {
	n := e.nodes[idx]
	if n.op == .op_col {
		name := e.strings[n.str_idx]
		mut found := false
		for i in 0 .. out.len {
			if out[i] == name {
				found = true
				break
			}
		}
		if !found && out.len < out.cap {
			out << name.clone()
		}
		return
	}
	if n.left >= 0 {
		expr_collect_cols_node(e, n.left, mut out)
	}
	if n.right >= 0 {
		expr_collect_cols_node(e, n.right, mut out)
	}
}

fn expr_collect_cols(e &Expr) []string {
	if !e.is_valid() {
		return []string{}
	}
	mut out := []string{cap: e.nodes.len}
	expr_collect_cols_node(e, e.root, mut out)
	return out
}

fn expr_node_has_col(e &Expr, idx int) bool {
	n := e.nodes[idx]
	if n.op == .op_col {
		return true
	}
	if n.left >= 0 && expr_node_has_col(e, n.left) {
		return true
	}
	if n.right >= 0 && expr_node_has_col(e, n.right) {
		return true
	}
	return false
}

fn eval_const_node(e &Expr, idx int, sem PlanSemantics) !EvalVal {
	// Empty caches are never accessed because expr_node_has_col == false.
	empty_idx := []int{}
	empty_views := []EvalColEntry{}
	return eval_expr_node(e, idx, empty_idx, empty_views, 0, sem)
}

fn eval_val_to_scalar_node(v EvalVal, mut dst_strs []string) ExprNode {
	if v.is_null {
		return ExprNode{
			op:     .op_lit
			scalar: scalar_null()
			depth:  1
		}
	}
	match v.kind {
		.bool_t {
			return ExprNode{ op: .op_lit, scalar: scalar_bool(v.bool_v), depth: 1 }
		}
		.i32_t {
			return ExprNode{ op: .op_lit, scalar: scalar_i32(v.i32_v), depth: 1 }
		}
		.i64_t {
			return ExprNode{ op: .op_lit, scalar: scalar_i64(v.i64_v), depth: 1 }
		}
		.u64_t {
			return ExprNode{ op: .op_lit, scalar: scalar_u64(v.u64_v), depth: 1 }
		}
		.f32_t {
			return ExprNode{ op: .op_lit, scalar: scalar_f32(v.f32_v), depth: 1 }
		}
		.f64_t {
			return ExprNode{ op: .op_lit, scalar: scalar_f64(v.f64_v), depth: 1 }
		}
		.string_t {
			sidx := dst_strs.len
			dst_strs << v.lit_str.clone()
			return ExprNode{
				op:      .op_lit
				str_idx: sidx
				scalar:  Scalar{ k: .string_val }
				depth:   1
			}
		}
		else {
			return ExprNode{ op: .op_lit, scalar: scalar_null(), depth: 1 }
		}
	}
}

fn fold_expr_subtree(e &Expr, idx int, sem PlanSemantics, mut dst_nodes []ExprNode, mut dst_strs []string, mut folded &int) int {
	n := e.nodes[idx]
	if n.op != .op_lit && !expr_node_has_col(e, idx) {
		if cv := eval_const_node(e, idx, sem) {
			if !cv.is_null {
				out_idx := dst_nodes.len
				dst_nodes << eval_val_to_scalar_node(cv, mut dst_strs)
				unsafe {
					*folded = *folded + 1
				}
				return out_idx
			}
		} else {
			errors.destroy_error(err)
		}
	}
	mut new_left := -1
	mut new_right := -1
	mut new_depth := 1
	if n.left >= 0 {
		new_left = fold_expr_subtree(e, n.left, sem, mut dst_nodes, mut dst_strs, mut folded)
		new_depth = dst_nodes[new_left].depth + 1
	}
	if n.right >= 0 {
		new_right = fold_expr_subtree(e, n.right, sem, mut dst_nodes, mut dst_strs, mut folded)
		rd := dst_nodes[new_right].depth + 1
		if rd > new_depth {
			new_depth = rd
		}
	}
	mut new_sidx := -1
	if n.str_idx >= 0 && n.str_idx < e.strings.len {
		new_sidx = dst_strs.len
		dst_strs << e.strings[n.str_idx].clone()
	}
	out_idx := dst_nodes.len
	dst_nodes << ExprNode{
		op:        n.op
		left:      new_left
		right:     new_right
		depth:     new_depth
		str_idx:   new_sidx
		scalar:    n.scalar
		cast_kind: n.cast_kind
	}
	return out_idx
}

fn expr_fold_constants(e &Expr, sem PlanSemantics) !(Expr, int) {
	if !e.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized expr')
	}
	mut nodes := []ExprNode{cap: e.nodes.len}
	mut strs := []string{cap: e.strings.len + 4}
	mut ok := false
	defer {
		if !ok {
			if strs.cap > 0 {
				unsafe { strs.free() }
			}
			if nodes.cap > 0 {
				unsafe { nodes.free() }
			}
		}
	}
	mut folded := 0
	new_root := fold_expr_subtree(e, e.root, sem, mut nodes, mut strs, mut &folded)
	ok = true
	return Expr{
		nodes:       nodes
		strings:     strs
		root:        new_root
		count:       nodes.len
		initialized: true
	}, folded
}

// destroy releases all flat expression node and string storage idempotently.
pub fn (mut e Expr) destroy() {
	if e.strings.cap > 0 {
		unsafe { e.strings.free() }
	}
	if e.nodes.cap > 0 {
		unsafe { e.nodes.free() }
	}
	e = Expr{}
}
