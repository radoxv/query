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
MODULE_DIRS := columnar
FMT_TARGETS := $(wildcard *.v) $(MODULE_DIRS) examples
VMOD_ROOT := $(CURDIR)/.build/vmodules
VMODULES_PATH := $(VMOD_ROOT):$(shell dirname '$(CURDIR)'):$(HOME)/.vmodules

.PHONY: vmod-shim test fmt vet lsan tsan lint check-imports check-docs ext-probe drift-check drift-gate bridge-provenance check package clean

vmod-shim:
	@mkdir -p '$(VMOD_ROOT)'
	@ln -sfn '$(CURDIR)' '$(VMOD_ROOT)/query'

test: vmod-shim
	V='$(V)' VMODULES='$(VMODULES_PATH)' python3 tools/test.py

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

# Verify thread-safe atomic refcounts on shared immutable Batch slices and Arrow exports.
TSAN_TESTS := columnar/columnar_test.v query_plan_test.v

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

# Verify external VMODULES consumer can import query + query.columnar without
# shadowing vlib, exercise flow/codec/collections/memory interop (V 0.5.3 -skip-unused check),
# and execute cleanly under both default GC and -gc none + ASan/LSan/UBSan.
ext-probe: vmod-shim
	@tmp='$(CURDIR)/.build/ext-probe.'$$$$; mkdir "$$tmp"; \
	trap 'rm -rf "$$tmp"' EXIT; \
	printf 'module main\nimport math\nimport os\nimport query\nimport query.columnar\nfn main() {\n\tassert query.version == "$(VERSION)"\n\t_ = math.is_finite(1.0)\n\t_ = os.temp_dir\n\t_ = columnar.NaNPolicy.allow_nan\n\t_ = query.JoinKind.inner\n}\n' > "$$tmp/shadow_probe.v"; \
	VMODULES='$(VMODULES_PATH)' '$(V)' -W -check "$$tmp/shadow_probe.v"; \
	printf 'module main\nimport base.context as bctx\nimport base.errors\nimport codec.schema\nimport collections.hash\nimport query\nimport query.columnar\nfn probe() ! {\n\tassert query.version == "$(VERSION)"\n\tfields := [\n\t\tschema.FieldSpec{ id: 1, name: "id", kind: .i64_t, requirement: .required },\n\t\tschema.FieldSpec{ id: 2, name: "temp", kind: .f64_t, requirement: .optional },\n\t]\n\tdefer { unsafe { fields.free() } }\n\tmut s := schema.new_schema("metrics", schema.SchemaVersion{ major: 1 }, fields, schema.SchemaLimits{ max_fields: 8, max_name_bytes: 32 })!\n\tdefer { s.destroy() }\n\tmut bb := columnar.new_batch_builder(&s, columnar.BatchConfig{ max_rows: 8, max_string_bytes: 64, nan_policy: .allow_nan })!\n\tdefer { bb.destroy() }\n\tbb.append_i64(0, 1)!\n\tbb.append_f64(1, 25.5)!\n\tbb.append_i64(0, 2)!\n\tbb.append_null(1)!\n\tmut batch := bb.finish()!\n\tdefer { batch.destroy() }\n\tmut pred := query.gt("temp", query.scalar_f64(20.0))!\n\tdefer { pred.destroy() }\n\tmut plan := query.scan_batch(&batch, query.PlanConfig{\n\t\tmax_nodes: 16\n\t\tmax_expr_nodes: 32\n\t\tsemantics: query.PlanSemantics{ nan_policy: .ieee_754, overflow_policy: .checked_error }\n\t})!\n\tdefer { plan.destroy() }\n\tplan.filter(&pred)!\n\tmut opt := query.optimize(&plan, query.OptimizerConfig{\n\t\tmode: .enabled\n\t\tpredicate_pushdown: true\n\t\tprojection_pushdown: true\n\t\tfilter_fusion: true\n\t\tconstant_folding: true\n\t})!\n\tdefer { opt.destroy() }\n\tmut ctx := bctx.background()\n\tmut res := opt.collect(mut ctx, query.ExecConfig{\n\t\tbatch_size: 4\n\t\tmemory_budget_bytes: 1 << 20\n\t\tspill_policy: .forbid_spill\n\t\thash_seed: hash.HashSeed{ k0: 1, k1: 2 }\n\t})!\n\tdefer { res.destroy() }\n\tassert res.row_count() == 1\n\tv, ok := res.column[f64]("temp")!.at(0)!\n\tassert ok && v == 25.5\n}\nfn main() {\n\tprobe() or {\n\t\terrors.destroy_error(err)\n\t\texit(1)\n\t}\n}\n' > "$$tmp/ext_probe.v"; \
	VMODULES='$(VMODULES_PATH)' '$(V)' -W -o "$$tmp/ext_gc" "$$tmp/ext_probe.v"; \
	"$$tmp/ext_gc"; \
	VMODULES='$(VMODULES_PATH)' '$(V)' -W -nocache -gc none -cc gcc -cflags '-O0 -fsanitize=address,leak,undefined' -o "$$tmp/ext_lsan" "$$tmp/ext_probe.v"; \
	ASAN_OPTIONS=detect_leaks=1:halt_on_error=1 LSAN_OPTIONS=exitcode=23 UBSAN_OPTIONS=halt_on_error=1:print_stacktrace=1 "$$tmp/ext_lsan"

lint:
	@test -n '$(VLINT)' || { echo 'vlint not found in PATH' >&2; exit 2; }
	'$(VLINT)' check-config --config vlint.toml .
	@rc=0; \
	out=$$('$(VLINT)' --config vlint.toml . 2>&1) || rc=$$?; \
	if [ -n "$$out" ]; then echo "$$out"; fi; \
	if [ "$$rc" -ne 0 ] || echo "$$out" | grep -qE 'warning:|warn\[|VL[0-9]{3}'; then exit 1; fi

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

package:
	tools/package.sh query '$(VERSION)' '$(EPOCH)' '$(OUT)' $(if $(BIN),'$(BIN)')

clean:
	rm -rf .build dist
