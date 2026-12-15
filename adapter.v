module query

import base.context as bctx
import base.errors
import codec.schema
import query.columnar

// ExternalArrowExecFn invokes an external Arrow-capable engine (e.g., DuckDB adapter)
// with a versioned typed PlanDescriptor and borrowed zero-copy Arrow input batches.
// Ownership: inputs are borrowed for the duration of the call (caller releases all inputs
// on both success and error); the callback returns a freshly owned ArrowBatchExport
// (constructed via columnar.adopt_raw_arrow_export or columnar.export_arrow_batch).
pub type ExternalArrowExecFn = fn (mut bctx.Context, &PlanDescriptor, []&columnar.ArrowBatchExport, voidptr) !columnar.ArrowBatchExport

// EngineCapabilities declares which logical operators an external engine supports.
pub struct EngineCapabilities {
pub:
	supports_filter    bool
	supports_project   bool
	supports_aggregate bool
	supports_join      bool
	supports_sort      bool
	supports_limit     bool
}

// ExternalEngineRef is a zero-boxing handle to an external Arrow query engine.
pub struct ExternalEngineRef {
	name_val  string
	caps      EngineCapabilities
	trust     EngineTrustPolicy
	exec_fn   ExternalArrowExecFn = unsafe { nil }
	user_data voidptr             = unsafe { nil }
	valid     bool
}

// new_external_engine_ref validates explicit EngineTrustPolicy and non-nil callback.
pub fn new_external_engine_ref(name string, caps EngineCapabilities, trust EngineTrustPolicy, exec_fn ExternalArrowExecFn, user_data voidptr) !ExternalEngineRef {
	if name == '' || trust == .unset || voidptr(exec_fn) == unsafe { nil } {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid external engine ref')
	}
	return ExternalEngineRef{
		name_val:  name
		caps:      caps
		trust:     trust
		exec_fn:   exec_fn
		user_data: user_data
		valid:     true
	}
}

// is_valid reports whether e holds a validated external engine callback and trust acknowledgement.
pub fn (e ExternalEngineRef) is_valid() bool {
	return e.valid && e.trust == .explicit_external_engine && voidptr(e.exec_fn) != unsafe { nil }
}

// name returns the engine identifier string.
pub fn (e ExternalEngineRef) name() string {
	return e.name_val
}

// capabilities returns the declared operator capability flags of e.
pub fn (e ExternalEngineRef) capabilities() EngineCapabilities {
	return e.caps
}

// execute_with_engine validates plan capabilities against eng, exports inputs via
// Arrow C Data Interface, delegates execution with a typed PlanDescriptor, imports
// the returned Arrow result under import_cfg, and verifies output schema parity
// against plan.output_schema() (failing closed with err_schema_mismatch on mismatch).
pub fn execute_with_engine(mut ctx bctx.Context, plan &Plan, eng ExternalEngineRef, import_cfg columnar.ArrowImportConfig) !columnar.Batch {
	import_cfg.validate() or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid arrow import config')
	}
	if !eng.is_valid() {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid external engine ref')
	}
	if plan == unsafe { nil } || !plan.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized plan')
	}
	check_ctx_ready(&ctx)!
	if plan.has_source || plan.has_unbound_schema {
		return errors.new_literal(err_unsupported, .unsupported, 'external engine adapter does not support source-backed plans')
	}
	for i in 0 .. plan.nodes.len {
		node := &plan.nodes[i]
		match node.kind {
			.node_scan_batch {}
			.node_scan_source {
				return errors.new_literal(err_unsupported, .unsupported, 'external engine adapter does not support scan_source')
			}
			.node_filter {
				if !eng.caps.supports_filter {
					return errors.new_literal(err_unsupported, .unsupported, 'external engine does not support filter')
				}
			}
			.node_project, .node_project_exprs {
				if !eng.caps.supports_project {
					return errors.new_literal(err_unsupported, .unsupported, 'external engine does not support project')
				}
			}
			.node_aggregate {
				if !eng.caps.supports_aggregate {
					return errors.new_literal(err_unsupported, .unsupported, 'external engine adapter does not support aggregate')
				}
			}
			.node_join {
				if !eng.caps.supports_join {
					return errors.new_literal(err_unsupported, .unsupported, 'external engine does not support join')
				}
			}
			.node_sort {
				if !eng.caps.supports_sort {
					return errors.new_literal(err_unsupported, .unsupported, 'external engine does not support sort')
				}
			}
			.node_limit {
				if !eng.caps.supports_limit {
					return errors.new_literal(err_unsupported, .unsupported, 'external engine does not support limit')
				}
			}
		}
	}

	mut desc := alloc_slot[PlanDescriptor]()!
	unsafe {
		*desc = plan.descriptor() or {
			free_slot(desc)
			return err
		}
	}
	defer {
		desc.destroy()
		free_slot(desc)
	}

	mut total_scan_batches := 0
	for i in 0 .. plan.nodes.len {
		if plan.nodes[i].kind == .node_scan_batch {
			total_scan_batches += plan.nodes[i].batches.len
		}
	}
	mut owned_exports := []columnar.ArrowBatchExport{cap: total_scan_batches}
	defer {
		for i in 0 .. owned_exports.len {
			owned_exports[i].release()
		}
		if owned_exports.cap > 0 {
			unsafe { owned_exports.free() }
		}
	}
	for i in 0 .. plan.nodes.len {
		if plan.nodes[i].kind == .node_scan_batch {
			for bi in 0 .. plan.nodes[i].batches.len {
				owned_exports << columnar.export_arrow_batch(&plan.nodes[i].batches[bi])!
			}
		}
	}
	mut borrowed_inputs := []&columnar.ArrowBatchExport{cap: owned_exports.len}
	defer {
		if borrowed_inputs.cap > 0 {
			unsafe { borrowed_inputs.free() }
		}
	}
	for i in 0 .. owned_exports.len {
		borrowed_inputs << unsafe { &owned_exports[i] }
	}

	mut out_export := alloc_slot[columnar.ArrowBatchExport]()!
	unsafe {
		*out_export = eng.exec_fn(mut ctx, desc, borrowed_inputs, eng.user_data) or {
			free_slot(out_export)
			return err
		}
	}
	defer {
		out_export.release()
		free_slot(out_export)
	}
	mut out_batch := columnar.import_arrow_export(mut out_export, import_cfg)!
	mut ok := false
	defer {
		if !ok {
			out_batch.destroy()
		}
	}
	mut expected := alloc_slot[schema.Schema]()!
	unsafe {
		*expected = plan.output_schema() or {
			free_slot(expected)
			return err
		}
	}
	defer {
		expected.destroy()
		free_slot(expected)
	}
	verify_batch_matches_schema(&out_batch, expected)!
	ok = true
	return out_batch
}
