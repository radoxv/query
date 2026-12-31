SHELL := /bin/bash
.SHELLFLAGS := -eu -o pipefail -c
export V_C_ERROR_BUG_REPORT_DISABLED := 1

# Verified compiler baseline is pinned in .v-version and tools/v-commit.
# If bootstrapping a local compiler archive under .toolchain/v, verify its
# SHA-256 before extraction and remove .toolchain/v/AGENTS.md after unzipping.
V ?= $(or $(wildcard .toolchain/v/v),$(shell command -v v))
VLINT ?= $(shell command -v vlint)
DRIFT ?= $(shell command -v drift)
VERSION := $(shell sed -n "s/^[[:space:]]*version: '\(.*\)'[[:space:]]*$$/\1/p" v.mod)
EPOCH := $(shell git log -1 --format=%ct 2>/dev/null || date +%s)
OUT ?= .build/dist
BIN ?=
MODULE_DIRS := columnar arrowstream
FMT_TARGETS := $(wildcard *.v) $(MODULE_DIRS) examples
VMOD_ROOT := $(CURDIR)/.build/vmodules
VMODULES_PATH := $(VMOD_ROOT):$(shell dirname '$(CURDIR)'):$(HOME)/.vmodules

COVERAGE_FILES := adapter.v aggregate.v arrowstream/arrowstream.v columnar/arrow.v \
	columnar/batch.v columnar/column.v columnar/columnar.v columnar/dictionary.v \
	columnar/metadata.v columnar/selection.v exec.v expr.v filter_vec.v flow_bridge.v \
	join.v optimizer.v plan.v pull.v query.v sort.v spill.v

.PHONY: vmod-shim test coverage fmt vet lsan tsan lint check-imports check-docs ext-probe drift-check drift-gate bridge-provenance check check-ci package clean

vmod-shim:
	@mkdir -p '$(VMOD_ROOT)'
	@ln -sfn '$(CURDIR)' '$(VMOD_ROOT)/query'

test: vmod-shim
	V='$(V)' VMODULES='$(VMODULES_PATH)' python3 tools/test.py

coverage: vmod-shim
	rm -rf -- .build/cover
	mkdir -p .build/cover
	VMODULES='$(VMODULES_PATH)' '$(V)' -coverage .build/cover test ./*_test.v $(MODULE_DIRS)
	'$(V)' cover --json .build/cover/report.json .build/cover
	@set --; for file in $(COVERAGE_FILES); do \
		path=$$(realpath -e -- "$$file") || exit 1; set -- "$$@" --expect "$$path"; \
	done; python3 tools/check_v_coverage.py .build/cover/report.json --fail-under 45 "$$@"

fmt:
	'$(V)' fmt -verify $(FMT_TARGETS)

vet: vmod-shim
	@mapfile -t v_files < <(find . -maxdepth 3 -name '*.v' ! -path './.build/*' ! -path './.vendor/*' ! -path './.toolchain/*' ! -path './tools/drift/*' | sed 's|^\./||' | sort); \
	if [ "$${#v_files[@]}" -eq 0 ]; then echo "no .v files found" >&2; exit 1; fi; \
	for f in "$${v_files[@]}"; do \
		out=$$(VMODULES='$(VMODULES_PATH)' '$(V)' vet "$$f" 2>&1); \
		if [ -n "$$out" ]; then echo "$$out" >&2; exit 1; fi; \
	done

# Compile and run every module test binary AND public example directly under
# -gc none + ASan/LSan/UBSan to verify 0 leaks without instrumenting vtest.
lsan: vmod-shim
	@mkdir -p .build/lsan
	@mapfile -t test_files < <(find . -maxdepth 2 \( -name '*_test.v' \) ! -path './tools/*' ! -path './.build/*' ! -path './.vendor/*' | sed 's|^\./||' | sort); \
	if [ "$${#test_files[@]}" -eq 0 ]; then echo "no *_test.v files found" >&2; exit 1; fi; \
	for f in "$${test_files[@]}"; do \
		slug="$${f%.v}"; \
		slug="$${slug//\//_}"; \
		out=".build/lsan/$$slug"; \
		echo "[lsan] $$f"; \
		VMODULES='$(VMODULES_PATH)' '$(V)' -nocache -skip-running -gc none -cc gcc -cflags '-O0 -fsanitize=address,leak,undefined' -o "$$out" "$$f"; \
		ASAN_OPTIONS=detect_leaks=1:halt_on_error=1 LSAN_OPTIONS=exitcode=23 \
		UBSAN_OPTIONS=halt_on_error=1:print_stacktrace=1 "$$out"; \
	done
	@shopt -s nullglob; examples=(examples/*/main.v); \
	if [ "$${#examples[@]}" -eq 0 ]; then echo "no examples/*/main.v files found" >&2; exit 1; fi; \
	for f in "$${examples[@]}"; do \
		dir="$${f%/main.v}"; \
		out=".build/lsan/$${dir//\//_}"; \
		echo "[lsan] $$f"; \
		VMODULES='$(VMODULES_PATH)' '$(V)' -nocache -gc none -cc gcc -cflags '-O0 -fsanitize=address,leak,undefined' -o "$$out" "$$dir"; \
		ASAN_OPTIONS=detect_leaks=1:halt_on_error=1 LSAN_OPTIONS=exitcode=23 \
		UBSAN_OPTIONS=halt_on_error=1:print_stacktrace=1 "$$out" >/dev/null; \
	done

# Verify thread-safe atomic refcounts on shared immutable Batch slices, PullCursor, and Arrow exports/streams.
TSAN_TESTS := columnar/columnar_test.v query_plan_test.v query_pull_test.v arrowstream/arrowstream_test.v

tsan: vmod-shim
	@mkdir -p .build/tsan
	@for f in $(TSAN_TESTS); do \
		slug="$${f%.v}"; \
		slug="$${slug//\//_}"; \
		out=".build/tsan/$$slug"; \
		echo "[tsan] $$f"; \
		VMODULES='$(VMODULES_PATH)' '$(V)' -nocache -skip-running -gc none -cc gcc -cflags '-O0 -fsanitize=thread' -o "$$out" "$$f"; \
		TSAN_OPTIONS=halt_on_error=1 setarch "$$(uname -m)" -R "$$out"; \
	done

# Verify external VMODULES consumer can import query + query.columnar + query.arrowstream without
# shadowing vlib, exercise PullFn / flow.SourceRef / Arrow C Stream interop (V 0.5.3 -skip-unused
# and multi_return_* safety check), and execute cleanly under both GC and -gc none + ASan/LSan/UBSan.
ext-probe: vmod-shim
	@tmp='$(CURDIR)/.build/ext-probe.'$$$$; mkdir "$$tmp"; \
	trap 'rm -rf "$$tmp"' EXIT; \
	printf 'module main\nimport math\nimport os\nimport query\nimport query.arrowstream\nimport query.columnar\nfn main() {\n\tassert query.version == "$(VERSION)"\n\t_ = math.is_finite(1.0)\n\t_ = os.temp_dir\n\t_ = columnar.NaNPolicy.allow_nan\n\t_ = columnar.ArrowFieldIdPolicy.preserve_required\n\t_ = columnar.DictCmpOp.eq\n\t_ = query.JoinKind.inner\n\t_ = query.err_blocking_plan\n\t_ = arrowstream.err_stream_abi\n}\n' > "$$tmp/shadow_probe.v"; \
	VMODULES='$(VMODULES_PATH)' '$(V)' -W -check "$$tmp/shadow_probe.v"; \
	printf '%s\n' \
		'module main' \
		'import base.context as bctx' \
		'import base.errors' \
		'import codec.schema' \
		'import collections.hash' \
		'import flow' \
		'import query' \
		'import query.arrowstream' \
		'import query.columnar' \
		'struct ExtPullState { mut: batch columnar.Batch; sent bool; closed int }' \
		'fn ext_pull_cb(mut ctx bctx.Context, user_data voidptr) !query.PullBatch {' \
		'	_ = ctx' \
		'	mut st := unsafe { &ExtPullState(user_data) }' \
		'	if st.sent { return query.PullBatch{ has_batch: false } }' \
		'	st.sent = true' \
		'	b := st.batch.slice(0, st.batch.row_count())!' \
		'	return query.PullBatch{ batch: b, has_batch: true }' \
		'}' \
		'fn ext_close_cb(user_data voidptr) { mut st := unsafe { &ExtPullState(user_data) }; st.closed++ }' \
		'fn ext_flow_cb(mut ctx bctx.Context, user_data voidptr) !(columnar.Batch, bool) {' \
		'	_ = ctx' \
		'	mut st := unsafe { &ExtPullState(user_data) }' \
		'	if st.sent { return columnar.Batch{}, false }' \
		'	st.sent = true' \
		'	b := st.batch.slice(0, st.batch.row_count())!' \
		'	return b, true' \
		'}' \
		'fn probe() ! {' \
		'	assert query.version == "$(VERSION)"' \
		'	fields := [' \
		'		schema.FieldSpec{ id: 10, name: "id", kind: .i64_t, requirement: .required },' \
		'		schema.FieldSpec{ id: 42, name: "temp", kind: .f64_t, requirement: .optional },' \
		'	]' \
		'	defer { unsafe { fields.free() } }' \
		'	mut s := schema.new_schema("metrics", schema.SchemaVersion{ major: 1 }, fields, schema.SchemaLimits{ max_fields: 8, max_name_bytes: 32 })!' \
		'	defer { s.destroy() }' \
		'	mut bb := columnar.new_batch_builder(&s, columnar.BatchConfig{ max_rows: 8, max_string_bytes: 64, nan_policy: .allow_nan })!' \
		'	defer { bb.destroy() }' \
		'	bb.append_i64(0, 1)!' \
		'	bb.append_f64(1, 25.5)!' \
		'	bb.append_i64(0, 2)!' \
		'	bb.append_null(1)!' \
		'	mut batch := bb.finish()!' \
		'	defer { batch.destroy() }' \
		'	mut pred := query.gt("temp", query.scalar_f64(20.0))!' \
		'	defer { pred.destroy() }' \
		'	pcfg := query.PlanConfig{ max_nodes: 16, max_expr_nodes: 32, semantics: query.PlanSemantics{ nan_policy: .ieee_754, overflow_policy: .checked_error } }' \
		'	ecfg := query.ExecConfig{ batch_size: 4, memory_budget_bytes: 1 << 20, spill_policy: .forbid_spill, hash_seed: hash.HashSeed{ k0: 1, k1: 2 } }' \
		'	mut plan := query.scan_batch(&batch, pcfg)!' \
		'	defer { plan.destroy() }' \
		'	plan.filter(&pred)!' \
		'	skeys := [query.SortKey{ column: "id", direction: .desc, nulls: .nulls_last }]' \
		'	defer { unsafe { skeys.free() } }' \
		'	plan.sort(skeys)!' \
		'	plan.limit(0, 1)!' \
		'	mut opt := query.optimize(&plan, query.OptimizerConfig{ mode: .enabled, predicate_pushdown: true, projection_pushdown: true, filter_fusion: true, constant_folding: true, topn_pushdown: true })!' \
		'	defer { opt.destroy() }' \
		'	mut ctx := bctx.background()' \
		'	defer { ctx.destroy() }' \
		'	mut res := opt.collect(mut ctx, ecfg)!' \
		'	defer { res.destroy() }' \
		'	assert res.row_count() == 1' \
		'	v, ok := res.column[f64]("temp")!.at(0)!' \
		'	assert ok && v == 25.5' \
		'	mut st_pull := ExtPullState{ batch: batch.slice(0, batch.row_count())! }' \
		'	defer { st_pull.batch.destroy() }' \
		'	pull_fn := query.PullFn(ext_pull_cb)' \
		'	close_fn := query.SourceCloseFn(ext_close_cb)' \
		'	src := query.new_source_ref(pull_fn, close_fn, voidptr(&st_pull))!' \
		'	mut sp := query.scan_schema(&s, pcfg)!' \
		'	defer { sp.destroy() }' \
		'	sp.filter(&pred)!' \
		'	mut pcur := sp.open_pull(mut ctx, src, ecfg)!' \
		'	mut sexp := arrowstream.export_pull_cursor(mut pcur)!' \
		'	defer { sexp.destroy() }' \
		'	mut rdr := arrowstream.import_arrow_stream_export(mut sexp, columnar.ArrowImportConfig{ policy: .zero_copy_adopt, nan_policy: .allow_nan, max_rows: 16, max_bytes: 1 << 20, schema_limits: schema.SchemaLimits{ max_fields: 8, max_name_bytes: 32 }, field_id_policy: .preserve_required })!' \
		'	defer { rdr.destroy() }' \
		'	mut rsch := rdr.schema()!' \
		'	defer { rsch.destroy() }' \
		'	assert rsch.field_at(0)!.id == 10' \
		'	assert rsch.field_at(1)!.id == 42' \
		'	mut pb1 := rdr.next(mut ctx)!' \
		'	assert pb1.has_batch && pb1.batch.row_count() == 1' \
		'	pb1.batch.destroy()' \
		'	pb2 := rdr.next(mut ctx)!' \
		'	assert !pb2.has_batch' \
		'	assert st_pull.closed == 1' \
		'	mut st_flow := ExtPullState{ batch: batch.slice(0, batch.row_count())! }' \
		'	defer { st_flow.batch.destroy() }' \
		'	fsrc := flow.new_source_ref[columnar.Batch](ext_flow_cb, voidptr(&st_flow))!' \
		'	mut fp := query.scan_source(&s, fsrc, pcfg)!' \
		'	defer { fp.destroy() }' \
		'	fp.limit(0, 1)!' \
		'	mut fcur := fp.execute_pull(mut ctx, ecfg)!' \
		'	defer { fcur.destroy() }' \
		'	mut fpb := fcur.next(mut ctx)!' \
		'	assert fpb.has_batch && fpb.batch.row_count() == 1' \
		'	fpb.batch.destroy()' \
		'}' \
		'fn main() { probe() or { errors.destroy_error(err); exit(1) } }' \
		> "$$tmp/ext_probe.v"; \
	VMODULES='$(VMODULES_PATH)' '$(V)' -W -o "$$tmp/ext_gc" "$$tmp/ext_probe.v"; \
	"$$tmp/ext_gc"; \
	VMODULES='$(VMODULES_PATH)' '$(V)' -W -nocache -gc none -cc gcc -cflags '-O0 -fsanitize=address,leak,undefined' -o "$$tmp/ext_lsan" "$$tmp/ext_probe.v"; \
	ASAN_OPTIONS=detect_leaks=1:halt_on_error=1 LSAN_OPTIONS=exitcode=23 UBSAN_OPTIONS=halt_on_error=1:print_stacktrace=1 "$$tmp/ext_lsan"

lint:
	'$(VLINT)' check-config --config vlint.toml .
	'$(VLINT)' --config vlint.toml --fail-on-warn --check-suppressions .

check-imports:
	python3 tools/check_imports.py

check-docs: vmod-shim
	V='$(V)' VMODULES='$(VMODULES_PATH)' python3 tools/check_docs.py --check-snippets

drift-check:
	@test -n '$(DRIFT)' || { echo 'drift not found in PATH' >&2; exit 2; }
	'$(DRIFT)' check .drift

drift-gate: bridge-provenance vmod-shim
	@test -n '$(DRIFT)' || { echo 'drift not found in PATH' >&2; exit 2; }
	@rm -rf .build/events .build/mut-events .build/resolved
	@mkdir -p .build/resolved .build/events .build/mut-events
	'$(DRIFT)' show .drift/contracts --as json --out .build/resolved >/dev/null
	'$(DRIFT)' mutants .drift/contracts --out .build/mutants.json >/dev/null
	VJOBS=1 VMODULES='$(VMODULES_PATH):$(CURDIR)/tools/drift/bridges' DRIFT_CLI='$(DRIFT)' \
		DRIFT_RESOLVED=.build/resolved DRIFT_EVENTS=.build/events \
		DRIFT_MUTANTS=.build/mutants.json DRIFT_MUTATION_EVENTS=.build/mut-events \
		'$(V)' -W -gc none test tools/drift/tests
	'$(DRIFT)' gate .drift/contracts --events .build/events \
		--mutants .build/mutants.json --mutation-events .build/mut-events --explain

bridge-provenance:
	sha256sum -c --quiet tools/drift/bridges/drift_v/PROVENANCE.sha256

check: check-imports check-docs ext-probe fmt vet test lsan lint drift-check drift-gate bridge-provenance

check-ci: check tsan

package:
	tools/package.sh query '$(VERSION)' '$(EPOCH)' '$(OUT)' $(if $(BIN),'$(BIN)')

clean:
	rm -rf .build dist
