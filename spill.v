module query

import base.errors
import codec
import codec.schema
import math
import os
import query.columnar

const spill_magic = [u8(`Q`), `R`, `Y`, `B`]!
const spill_version = u16(1)
const spill_max_rows = 10_000_000
const spill_max_cols = 4096
const spill_max_name_bytes = 256

// SpillStore manages bounded CRC32C-framed spill partitions under SpillPolicy.
// Single owner; call close() for fallible cleanup or destroy() idempotently.
pub struct SpillStore {
mut:
	policy       SpillPolicy
	dir          string
	store_id     u64
	max_bytes    u64
	used_bytes   u64
	batch_count  u64
	mem_frames   [][]u8
	file_paths   []string
	file_sizes   []u64
	orphan_paths []string
	closing      bool
	initialized  bool
}

fn spill_validate_path(path string, max_len int) ! {
	if path == '' {
		return errors.new_literal(err_invalid_config, .invalid_input, 'spill path must not be empty')
	}
	if path.len >= max_len {
		return errors.new_literal(err_invalid_config, .invalid_input, 'spill path too long')
	}
	for i in 0 .. path.len {
		if path[i] == 0 {
			return errors.new_literal(err_invalid_config, .invalid_input, 'spill path contains NUL')
		}
	}
}

fn spill_ensure_dir(dir string) ! {
	spill_validate_path(dir, 3968)!
	$if windows {
		if !os.exists(dir) {
			os.mkdir_all(dir) or {
				unsafe { err.free() }
				return errors.new_literal(err_io_failed, .unavailable, 'failed to create spill directory')
			}
		}
		if !os.is_dir(dir) {
			return errors.new_literal(err_io_failed, .unavailable, 'spill path is not a directory')
		}
	} $else {
		mut buf := [4096]u8{}
		for i in 0 .. dir.len {
			buf[i] = dir[i]
			if dir[i] == `/` && i > 0 {
				buf[i + 1] = 0
				unsafe { C.mkdir(&char(&buf[0]), 0o755) }
				buf[i + 1] = `/`
			}
		}
		buf[dir.len] = 0
		unsafe { C.mkdir(&char(&buf[0]), 0o755) }
		dfd := unsafe {
			// vlint:allow(ffi-open-missing-nofollow): Directory fd only validates spill_dir existence; symlinked scratch directories (e.g. /tmp on macOS) are valid while spill file opens enforce O_NOFOLLOW.
			C.open(&char(&buf[0]), C.O_RDONLY | C.O_DIRECTORY | C.O_CLOEXEC, 0)
		}
		if dfd < 0 {
			return errors.new_literal(err_io_failed, .unavailable, 'spill path is not a directory')
		}
		_ = unsafe { C.close(dfd) }
	}
}

fn spill_unlink_path(path string) bool {
	if path == '' || path.len >= 4096 {
		return false
	}
	for i in 0 .. path.len {
		if path[i] == 0 {
			return false
		}
	}
	$if windows {
		os.rm(path) or {
			code := errors.code_of(err)
			mut msg := err.msg()
			unsafe {
				err.free()
				msg.free()
			}
			return code == os.error_code_noent
		}
		return true
	} $else {
		mut buf := [4096]u8{}
		for i in 0 .. path.len {
			buf[i] = path[i]
		}
		buf[path.len] = 0
		rc := unsafe { C.remove(&char(&buf[0])) }
		if rc == 0 {
			return true
		}
		return C.errno == C.ENOENT
	}
}

// Returns: 0 = ok, -1 = invalid path, -2 = open/exists failed (nothing created), -3 = write/close failed (file created).
fn spill_write_file_exclusive(path string, data []u8) int {
	spill_validate_path(path, 4096) or {
		errors.destroy_error(err)
		return -1
	}
	$if windows {
		if os.exists(path) {
			return -2
		}
		mut f := os.open_file(path, 'wb') or {
			unsafe { err.free() }
			return -2
		}
		mut written := 0
		for written < data.len {
			n := f.write(data[written..]) or {
				unsafe { err.free() }
				f.close()
				return -3
			}
			if n <= 0 {
				f.close()
				return -3
			}
			written += n
		}
		f.flush()
		f.close()
		return 0
	} $else {
		mut buf := [4096]u8{}
		for i in 0 .. path.len {
			buf[i] = path[i]
		}
		buf[path.len] = 0
		fd := unsafe {
			C.open(&char(&buf[0]), C.O_WRONLY | C.O_CREAT | C.O_EXCL | C.O_CLOEXEC | C.O_NOFOLLOW,
				0o600)
		}
		if fd < 0 {
			return -2
		}
		mut written := 0
		for written < data.len {
			n := unsafe { C.write(fd, &u8(data.data) + written, uint(data.len - written)) }
			if n < 0 {
				if C.errno == C.EINTR {
					continue
				}
				_ = unsafe { C.close(fd) }
				return -3
			}
			if n == 0 {
				_ = unsafe { C.close(fd) }
				return -3
			}
			written += int(n)
		}
		if unsafe { C.close(fd) } != 0 {
			return -3
		}
		return 0
	}
}

fn spill_read_file_bounded(path string, max_bytes u64) ![]u8 {
	spill_validate_path(path, 4096)!
	$if windows {
		raw := os.read_bytes(path) or {
			unsafe { err.free() }
			return errors.new_literal(err_io_failed, .unavailable, 'failed to read spill file')
		}
		if u64(raw.len) > max_bytes {
			if raw.cap > 0 {
				unsafe { raw.free() }
			}
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'spill file exceeds max_bytes')
		}
		return raw
	} $else {
		mut pbuf := [4096]u8{}
		for i in 0 .. path.len {
			pbuf[i] = path[i]
		}
		pbuf[path.len] = 0
		fd := unsafe { C.open(&char(&pbuf[0]), C.O_RDONLY | C.O_CLOEXEC | C.O_NOFOLLOW, 0) }
		if fd < 0 {
			return errors.new_literal(err_io_failed, .unavailable, 'failed to read spill file')
		}
		mut out := []u8{cap: 1024}
		mut ok := false
		defer {
			_ = unsafe { C.close(fd) }
			if !ok && out.cap > 0 {
				unsafe { out.free() }
			}
		}
		mut scratch := [8192]u8{}
		for {
			n := unsafe { C.read(fd, &scratch[0], uint(scratch.len)) }
			if n < 0 {
				if C.errno == C.EINTR {
					continue
				}
				return errors.new_literal(err_io_failed, .unavailable, 'failed to read spill file')
			}
			if n == 0 {
				break
			}
			nr := int(n)
			if u64(nr) > max_bytes || u64(out.len) > max_bytes - u64(nr) {
				return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'spill file exceeds max_bytes')
			}
			ensure_u8_buf_cap(mut out, nr)
			for i in 0 .. nr {
				out << scratch[i]
			}
		}
		ok = true
		return out
	}
}

// new_spill_store creates a bounded SpillStore obeying policy, dir (for .spill_to_dir), and max_bytes.
pub fn new_spill_store(policy SpillPolicy, dir string, max_bytes u64) !SpillStore {
	if policy == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'spill policy must not be unset')
	}
	if policy == .spill_to_dir && (dir == '' || max_bytes == 0) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'spill_to_dir requires dir and max_bytes > 0')
	}
	if policy == .spill_memory_codec && max_bytes == 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'spill_memory_codec requires max_bytes > 0')
	}
	if policy == .spill_to_dir {
		spill_ensure_dir(dir)!
	}
	s_dir := clone_owned_str(dir)
	sid := (u64(os.getpid()) << 32) ^ (next_spill_store_seq() * u64(0x9e3779b97f4a7c15))
	return SpillStore{
		policy:      policy
		dir:         s_dir
		store_id:    sid
		max_bytes:   max_bytes
		initialized: true
	}
}

fn spill_write_u16_le(mut dst []u8, v u16) {
	dst << u8(v)
	dst << u8(v >> 8)
}

fn spill_write_u32_le(mut dst []u8, v u32) {
	dst << u8(v)
	dst << u8(v >> 8)
	dst << u8(v >> 16)
	dst << u8(v >> 24)
}

fn spill_write_u64_le(mut dst []u8, v u64) {
	dst << u8(v)
	dst << u8(v >> 8)
	dst << u8(v >> 16)
	dst << u8(v >> 24)
	dst << u8(v >> 32)
	dst << u8(v >> 40)
	dst << u8(v >> 48)
	dst << u8(v >> 56)
}

fn spill_write_str(mut dst []u8, s string) {
	spill_write_u32_le(mut dst, u32(s.len))
	for i in 0 .. s.len {
		dst << s[i]
	}
}

fn spill_encode_column(batch &columnar.Batch, col_idx int, kind schema.FieldKind, rows int, mut payload []u8) ! {
	bm_bytes := int((u64(rows) + 7) / 8)
	spill_write_u32_le(mut payload, u32(bm_bytes))
	bm_start := payload.len
	for _ in 0 .. bm_bytes {
		payload << u8(0)
	}
	match kind {
		.bool_t {
			bv := batch.bool_column_at(col_idx)!
			spill_write_u32_le(mut payload, u32(rows))
			for r in 0 .. rows {
				v, valid := bv.at(r)!
				if valid {
					payload[bm_start + (r >> 3)] |= u8(1) << u8(r & 7)
					payload << if v { u8(1) } else { u8(0) }
				} else {
					payload << u8(0)
				}
			}
		}
		.i8_t {
			cv := batch.column_at[i8](col_idx)!
			spill_write_u32_le(mut payload, u32(rows))
			for r in 0 .. rows {
				v, valid := cv.at(r)!
				if valid {
					payload[bm_start + (r >> 3)] |= u8(1) << u8(r & 7)
					payload << u8(v)
				} else {
					payload << u8(0)
				}
			}
		}
		.u8_t {
			cv := batch.column_at[u8](col_idx)!
			spill_write_u32_le(mut payload, u32(rows))
			for r in 0 .. rows {
				v, valid := cv.at(r)!
				if valid {
					payload[bm_start + (r >> 3)] |= u8(1) << u8(r & 7)
					payload << v
				} else {
					payload << u8(0)
				}
			}
		}
		.i16_t {
			cv := batch.column_at[i16](col_idx)!
			spill_write_u32_le(mut payload, u32(rows * 2))
			for r in 0 .. rows {
				v, valid := cv.at(r)!
				if valid {
					payload[bm_start + (r >> 3)] |= u8(1) << u8(r & 7)
					spill_write_u16_le(mut payload, u16(v))
				} else {
					spill_write_u16_le(mut payload, 0)
				}
			}
		}
		.u16_t {
			cv := batch.column_at[u16](col_idx)!
			spill_write_u32_le(mut payload, u32(rows * 2))
			for r in 0 .. rows {
				v, valid := cv.at(r)!
				if valid {
					payload[bm_start + (r >> 3)] |= u8(1) << u8(r & 7)
					spill_write_u16_le(mut payload, v)
				} else {
					spill_write_u16_le(mut payload, 0)
				}
			}
		}
		.u32_t {
			cv := batch.column_at[u32](col_idx)!
			spill_write_u32_le(mut payload, u32(rows * 4))
			for r in 0 .. rows {
				v, valid := cv.at(r)!
				if valid {
					payload[bm_start + (r >> 3)] |= u8(1) << u8(r & 7)
					spill_write_u32_le(mut payload, v)
				} else {
					spill_write_u32_le(mut payload, 0)
				}
			}
		}
		.i32_t {
			cv := batch.column_at[i32](col_idx)!
			spill_write_u32_le(mut payload, u32(rows * 4))
			for r in 0 .. rows {
				v, valid := cv.at(r)!
				if valid {
					payload[bm_start + (r >> 3)] |= u8(1) << u8(r & 7)
					spill_write_u32_le(mut payload, u32(v))
				} else {
					spill_write_u32_le(mut payload, 0)
				}
			}
		}
		.i64_t {
			cv := batch.column_at[i64](col_idx)!
			spill_write_u32_le(mut payload, u32(rows * 8))
			for r in 0 .. rows {
				v, valid := cv.at(r)!
				if valid {
					payload[bm_start + (r >> 3)] |= u8(1) << u8(r & 7)
					spill_write_u64_le(mut payload, u64(v))
				} else {
					spill_write_u64_le(mut payload, 0)
				}
			}
		}
		.u64_t {
			cv := batch.column_at[u64](col_idx)!
			spill_write_u32_le(mut payload, u32(rows * 8))
			for r in 0 .. rows {
				v, valid := cv.at(r)!
				if valid {
					payload[bm_start + (r >> 3)] |= u8(1) << u8(r & 7)
					spill_write_u64_le(mut payload, v)
				} else {
					spill_write_u64_le(mut payload, 0)
				}
			}
		}
		.f32_t {
			cv := batch.column_at[f32](col_idx)!
			spill_write_u32_le(mut payload, u32(rows * 4))
			for r in 0 .. rows {
				v, valid := cv.at(r)!
				if valid {
					payload[bm_start + (r >> 3)] |= u8(1) << u8(r & 7)
					spill_write_u32_le(mut payload, math.f32_bits(v))
				} else {
					spill_write_u32_le(mut payload, 0)
				}
			}
		}
		.f64_t {
			cv := batch.column_at[f64](col_idx)!
			spill_write_u32_le(mut payload, u32(rows * 8))
			for r in 0 .. rows {
				v, valid := cv.at(r)!
				if valid {
					payload[bm_start + (r >> 3)] |= u8(1) << u8(r & 7)
					spill_write_u64_le(mut payload, math.f64_bits(v))
				} else {
					spill_write_u64_le(mut payload, 0)
				}
			}
		}
		.string_t {
			sv := batch.string_column_at(col_idx)!
			spill_write_u32_le(mut payload, u32(rows + 1))
			mut cur_off := i32(0)
			spill_write_u32_le(mut payload, u32(cur_off))
			mut total_data := 0
			for r in 0 .. rows {
				ts, valid := sv.at(r)!
				if valid {
					payload[bm_start + (r >> 3)] |= u8(1) << u8(r & 7)
					cur_off += i32(ts.len())
					total_data += ts.len()
				}
				spill_write_u32_le(mut payload, u32(cur_off))
			}
			spill_write_u32_le(mut payload, u32(total_data))
			for r in 0 .. rows {
				ts, valid := sv.at(r)!
				if valid {
					for bi in 0 .. ts.len() {
						payload << ts.byte_at(bi)!
					}
				}
			}
		}
		.bytes_t {
			bv := batch.bytes_column_at(col_idx)!
			spill_write_u32_le(mut payload, u32(rows + 1))
			mut cur_off := i32(0)
			spill_write_u32_le(mut payload, u32(cur_off))
			mut total_data := 0
			for r in 0 .. rows {
				v, valid := bv.at(r)!
				if valid {
					payload[bm_start + (r >> 3)] |= u8(1) << u8(r & 7)
					cur_off += i32(v.len())
					total_data += v.len()
				}
				spill_write_u32_le(mut payload, u32(cur_off))
			}
			spill_write_u32_le(mut payload, u32(total_data))
			for r in 0 .. rows {
				v, valid := bv.at(r)!
				if valid {
					for bi in 0 .. v.len() {
						payload << v.at(bi)!
					}
				}
			}
		}
		else {
			return errors.new_literal(err_unsupported, .unsupported, 'unsupported column kind in spill')
		}
	}
}

fn spill_validate_field_kind(kind_u8 u8) !schema.FieldKind {
	if kind_u8 < u8(schema.FieldKind.bool_t) || kind_u8 > u8(schema.FieldKind.string_t) {
		return errors.new_literal(err_corrupt_spill, .corrupt, 'invalid field kind in spill')
	}
	return unsafe { schema.FieldKind(kind_u8) }
}

fn spill_validate_field_requirement(req_u8 u8) !schema.FieldRequirement {
	if req_u8 < u8(schema.FieldRequirement.required)
		|| req_u8 > u8(schema.FieldRequirement.deprecated) {
		return errors.new_literal(err_corrupt_spill, .corrupt, 'invalid field requirement in spill')
	}
	return unsafe { schema.FieldRequirement(req_u8) }
}

fn spill_add_size(cur u64, delta u64, limit u64) !u64 {
	if delta > limit || cur > limit - delta {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'spill frame exceeds max_frame_bytes')
	}
	return cur + delta
}

fn spill_compute_payload_size(batch &columnar.Batch, s &schema.Schema, rows int, cols int, max_payload u64) !u64 {
	if cols <= 0 || cols > spill_max_cols || rows < 0 || rows > spill_max_rows {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'spill batch dimensions exceed representable limits')
	}
	sname := s.name()
	if sname == '' || sname.len > spill_max_name_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'spill schema name exceeds representable limit')
	}
	// magic(4) + ver(2) + rows(4) + cols(4) + str_len(4) + sname
	mut total := spill_add_size(0, u64(18 + sname.len), max_payload)!
	bm_len := (u64(rows) + 7) / 8
	for ci in 0 .. cols {
		fv := s.field_at(ci)!
		_ = spill_validate_field_kind(u8(fv.kind))!
		_ = spill_validate_field_requirement(u8(fv.requirement))!
		if fv.name == '' || fv.name.len > spill_max_name_bytes {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'spill field name exceeds representable limit')
		}
		// fid(4) + kind(1) + req(1) + fname_len(4) + fname + bm_len_u32(4) + bm_len
		total = spill_add_size(total, u64(14 + fv.name.len) + bm_len, max_payload)!
		if fv.kind == .string_t {
			sv := batch.string_column_at(ci)!
			mut var_bytes := u64(0)
			for r in 0 .. rows {
				ts, valid := sv.at(r)!
				if valid {
					var_bytes = spill_add_size(var_bytes, u64(ts.len()), u64(max_i32))!
				}
			}
			// off_count(4) + (rows+1)*4 + data_len(4) + var_bytes
			total = spill_add_size(total, u64(8) + u64(rows + 1) * 4 + var_bytes, max_payload)!
		} else if fv.kind == .bytes_t {
			bv := batch.bytes_column_at(ci)!
			mut var_bytes := u64(0)
			for r in 0 .. rows {
				v, valid := bv.at(r)!
				if valid {
					var_bytes = spill_add_size(var_bytes, u64(v.len()), u64(max_i32))!
				}
			}
			total = spill_add_size(total, u64(8) + u64(rows + 1) * 4 + var_bytes, max_payload)!
		} else {
			elem_size := match fv.kind {
				.bool_t, .i8_t, .u8_t { u64(1) }
				.i16_t, .u16_t { u64(2) }
				.i32_t, .u32_t, .f32_t { u64(4) }
				.i64_t, .u64_t, .f64_t { u64(8) }
				else {
					return errors.new_literal(err_unsupported, .unsupported, 'unsupported column kind in spill')
				}
			}
			// data_len(4) + rows*elem_size
			total = spill_add_size(total, u64(4) + u64(rows) * elem_size, max_payload)!
		}
	}
	return total
}

// encode_batch_frame serializes batch into a CRC32C-verified codec frame.
pub fn encode_batch_frame(batch &columnar.Batch, max_frame_bytes u64) ![]u8 {
	if batch == unsafe { nil } || !batch.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized batch')
	}
	if max_frame_bytes == 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'max_frame_bytes must be positive')
	}
	overhead := u64(codec.frame_header_bytes + codec.frame_checksum_bytes)
	if overhead > max_frame_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'spill frame exceeds max_frame_bytes')
	}
	max_payload := max_frame_bytes - overhead
	mut s := alloc_slot[schema.Schema]()!
	unsafe {
		*s = batch.clone_schema() or {
			free_slot(s)
			return err
		}
	}
	defer {
		s.destroy()
		free_slot(s)
	}
	rows := batch.row_count()
	cols := batch.column_count()
	exact_payload := spill_compute_payload_size(batch, s, rows, cols, max_payload)!
	if exact_payload > u64(max_i32) {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'spill payload exceeds max_i32')
	}
	mut payload := []u8{cap: int(exact_payload)}
	defer {
		if payload.cap > 0 {
			unsafe { payload.free() }
		}
	}
	for b in spill_magic {
		payload << b
	}
	spill_write_u16_le(mut payload, spill_version)
	spill_write_u32_le(mut payload, u32(rows))
	spill_write_u32_le(mut payload, u32(cols))
	spill_write_str(mut payload, s.name())

	for ci in 0 .. cols {
		fv := s.field_at(ci)!
		spill_write_u32_le(mut payload, fv.id)
		payload << u8(fv.kind)
		payload << u8(fv.requirement)
		spill_write_str(mut payload, fv.name)
		spill_encode_column(batch, ci, fv.kind, rows, mut payload)!
	}

	if u64(payload.len) > max_payload {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'spill frame exceeds max_frame_bytes')
	}
	limits := codec.Limits{
		max_frame_bytes:   max_frame_bytes
		max_nesting_depth: 16
		max_elements:      1_000_000
		max_string_bytes:  max_frame_bytes
	}
	total_cap := payload.len + codec.frame_header_bytes + codec.frame_checksum_bytes
	mut frame := []u8{len: total_cap, cap: total_cap}
	mut ok := false
	defer {
		if !ok && frame.cap > 0 {
			unsafe { frame.free() }
		}
	}
	written := codec.encode_frame_into(mut frame, payload, .crc32c, limits) or {
		errors.destroy_error(err)
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'codec encode_frame_into failed')
	}
	if written < frame.len {
		mut trimmed := []u8{len: written, cap: written}
		for i in 0 .. written {
			trimmed[i] = frame[i]
		}
		unsafe { frame.free() }
		ok = true
		return trimmed
	}
	ok = true
	return frame
}

struct SpillDecodedCol {
	spec       schema.FieldSpec
	bm_start   int
	bm_len     int
	off_start  int
	off_count  int
	data_start int
	data_len   int
}

fn spill_read_u16_le(buf []u8, mut pos &int) !u16 {
	if *pos + 2 > buf.len {
		return errors.new_literal(err_corrupt_spill, .corrupt, 'spill truncated u16')
	}
	p := *pos
	unsafe {
		*pos = p + 2
	}
	return u16(buf[p]) | (u16(buf[p + 1]) << 8)
}

fn spill_read_u32_le(buf []u8, mut pos &int) !u32 {
	if *pos + 4 > buf.len {
		return errors.new_literal(err_corrupt_spill, .corrupt, 'spill truncated u32')
	}
	p := *pos
	unsafe {
		*pos = p + 4
	}
	return u32(buf[p]) | (u32(buf[p + 1]) << 8) | (u32(buf[p + 2]) << 16) | (u32(buf[p + 3]) << 24)
}

fn spill_read_str_slice(buf []u8, mut pos &int) !string {
	slen := spill_read_u32_le(buf, mut pos)!
	if u64(slen) > u64(buf.len - *pos) {
		return errors.new_literal(err_corrupt_spill, .corrupt, 'spill string out of bounds')
	}
	p := *pos
	unsafe {
		*pos = p + int(slen)
	}
	if slen == 0 {
		return ''
	}
	return unsafe { tos(&buf[p], int(slen)) }
}

fn spill_bm_is_valid(buf []u8, bm_start int, row int) bool {
	return ((buf[bm_start + (row >> 3)] >> u8(row & 7)) & 1) != 0
}

fn spill_decode_u16_at(buf []u8, data_start int, row int) u16 {
	p := data_start + row * 2
	return u16(buf[p]) | (u16(buf[p + 1]) << 8)
}

fn spill_decode_i32_at(buf []u8, data_start int, row int) i32 {
	p := data_start + row * 4
	v := u32(buf[p]) | (u32(buf[p + 1]) << 8) | (u32(buf[p + 2]) << 16) | (u32(buf[p + 3]) << 24)
	return i32(v)
}

fn spill_decode_u64_at(buf []u8, data_start int, row int) u64 {
	p := data_start + row * 8
	return u64(buf[p]) | (u64(buf[p + 1]) << 8) | (u64(buf[p + 2]) << 16) | (u64(buf[p + 3]) << 24) | (u64(buf[p + 4]) << 32) | (u64(buf[p + 5]) << 40) | (u64(buf[p + 6]) << 48) | (u64(buf[p + 7]) << 56)
}

fn spill_populate_column(mut bb columnar.BatchBuilder, ci int, col SpillDecodedCol, payload []u8, rows int) ! {
	match col.spec.kind {
		.bool_t {
			for r in 0 .. rows {
				if !spill_bm_is_valid(payload, col.bm_start, r) {
					bb.append_null(ci)!
				} else {
					bb.append_bool(ci, payload[col.data_start + r] != 0)!
				}
			}
		}
		.i8_t {
			for r in 0 .. rows {
				if !spill_bm_is_valid(payload, col.bm_start, r) {
					bb.append_null(ci)!
				} else {
					bb.append_i8(ci, i8(payload[col.data_start + r]))!
				}
			}
		}
		.u8_t {
			for r in 0 .. rows {
				if !spill_bm_is_valid(payload, col.bm_start, r) {
					bb.append_null(ci)!
				} else {
					bb.append_u8(ci, payload[col.data_start + r])!
				}
			}
		}
		.i16_t {
			for r in 0 .. rows {
				if !spill_bm_is_valid(payload, col.bm_start, r) {
					bb.append_null(ci)!
				} else {
					bb.append_i16(ci, i16(spill_decode_u16_at(payload, col.data_start, r)))!
				}
			}
		}
		.u16_t {
			for r in 0 .. rows {
				if !spill_bm_is_valid(payload, col.bm_start, r) {
					bb.append_null(ci)!
				} else {
					bb.append_u16(ci, spill_decode_u16_at(payload, col.data_start, r))!
				}
			}
		}
		.u32_t {
			for r in 0 .. rows {
				if !spill_bm_is_valid(payload, col.bm_start, r) {
					bb.append_null(ci)!
				} else {
					bb.append_u32(ci, u32(spill_decode_i32_at(payload, col.data_start, r)))!
				}
			}
		}
		.i32_t {
			for r in 0 .. rows {
				if !spill_bm_is_valid(payload, col.bm_start, r) {
					bb.append_null(ci)!
				} else {
					bb.append_i32(ci, spill_decode_i32_at(payload, col.data_start, r))!
				}
			}
		}
		.i64_t {
			for r in 0 .. rows {
				if !spill_bm_is_valid(payload, col.bm_start, r) {
					bb.append_null(ci)!
				} else {
					bb.append_i64(ci, i64(spill_decode_u64_at(payload, col.data_start, r)))!
				}
			}
		}
		.u64_t {
			for r in 0 .. rows {
				if !spill_bm_is_valid(payload, col.bm_start, r) {
					bb.append_null(ci)!
				} else {
					bb.append_u64(ci, spill_decode_u64_at(payload, col.data_start, r))!
				}
			}
		}
		.f32_t {
			for r in 0 .. rows {
				if !spill_bm_is_valid(payload, col.bm_start, r) {
					bb.append_null(ci)!
				} else {
					bits := u32(spill_decode_i32_at(payload, col.data_start, r))
					bb.append_f32(ci, math.f32_from_bits(bits))!
				}
			}
		}
		.f64_t {
			for r in 0 .. rows {
				if !spill_bm_is_valid(payload, col.bm_start, r) {
					bb.append_null(ci)!
				} else {
					bits := spill_decode_u64_at(payload, col.data_start, r)
					bb.append_f64(ci, math.f64_from_bits(bits))!
				}
			}
		}
		.string_t {
			for r in 0 .. rows {
				if !spill_bm_is_valid(payload, col.bm_start, r) {
					bb.append_null(ci)!
				} else {
					o0 := spill_decode_i32_at(payload, col.off_start, r)
					o1 := spill_decode_i32_at(payload, col.off_start, r + 1)
					if o0 < 0 || o1 < o0 || o1 > col.data_len {
						return errors.new_literal(err_corrupt_spill, .corrupt, 'spill string offsets corrupt')
					}
					slen := int(o1 - o0)
					s := if slen == 0 {
						''
					} else {
						unsafe { tos(&payload[col.data_start + int(o0)], slen) }
					}
					bb.append_string(ci, s) or {
						errors.destroy_error(err)
						return errors.new_literal(err_corrupt_spill, .corrupt, 'spill string append failed')
					}
				}
			}
		}
		.bytes_t {
			for r in 0 .. rows {
				if !spill_bm_is_valid(payload, col.bm_start, r) {
					bb.append_null(ci)!
				} else {
					o0 := spill_decode_i32_at(payload, col.off_start, r)
					o1 := spill_decode_i32_at(payload, col.off_start, r + 1)
					if o0 < 0 || o1 < o0 || o1 > col.data_len {
						return errors.new_literal(err_corrupt_spill, .corrupt, 'spill bytes offsets corrupt')
					}
					blen := int(o1 - o0)
					slice := if blen == 0 {
						[]u8{}
					} else {
						payload[col.data_start + int(o0)..col.data_start + int(o1)]
					}
					bb.append_bytes(ci, slice)!
				}
			}
		}
		else {
			return errors.new_literal(err_corrupt_spill, .corrupt, 'unsupported spill field kind')
		}
	}
}

fn spill_parse_columns(payload []u8, mut pos &int, rows int, cols int, mut specs []schema.FieldSpec, mut decoded_cols []SpillDecodedCol) !int {
	mut max_str_bytes := 1024
	mut prev_fid := u32(0)
	for ci in 0 .. cols {
		fid := spill_read_u32_le(payload, mut pos)!
		if fid == 0 || (ci > 0 && fid <= prev_fid) {
			return errors.new_literal(err_corrupt_spill, .corrupt, 'non-ascending or zero field id in spill')
		}
		prev_fid = fid
		if payload.len - *pos < 2 {
			return errors.new_literal(err_corrupt_spill, .corrupt, 'spill column header truncated')
		}
		kind_u8 := payload[*pos]
		req_u8 := payload[*pos + 1]
		unsafe {
			*pos = *pos + 2
		}
		kind := spill_validate_field_kind(kind_u8)!
		req := spill_validate_field_requirement(req_u8)!
		fname := spill_read_str_slice(payload, mut pos)!
		if fname == '' {
			return errors.new_literal(err_corrupt_spill, .corrupt, 'empty field name in spill')
		}
		bm_len := spill_read_u32_le(payload, mut pos)!
		expected_bm := u32((u64(rows) + 7) / 8)
		if bm_len != expected_bm || u64(bm_len) > u64(payload.len - *pos) {
			return errors.new_literal(err_corrupt_spill, .corrupt, 'invalid bitmap length in spill')
		}
		bm_start := *pos
		unsafe {
			*pos = *pos + int(bm_len)
		}
		if req == .required {
			for r in 0 .. rows {
				if ((payload[bm_start + (r >> 3)] >> u8(r & 7)) & u8(1)) == 0 {
					return errors.new_literal(err_corrupt_spill, .corrupt, 'null value in required spill column')
				}
			}
		}

		mut off_start := 0
		mut off_count := 0
		mut data_len := 0
		if kind in [.string_t, .bytes_t] {
			oc := spill_read_u32_le(payload, mut pos)!
			if oc != u32(rows + 1) || u64(oc) * 4 > u64(payload.len - *pos) {
				return errors.new_literal(err_corrupt_spill, .corrupt, 'invalid offset count in spill')
			}
			off_start = *pos
			off_count = int(oc)
			unsafe {
				*pos = *pos + off_count * 4
			}
			dl := spill_read_u32_le(payload, mut pos)!
			if u64(dl) > u64(payload.len - *pos) {
				return errors.new_literal(err_corrupt_spill, .corrupt, 'invalid varwidth data length in spill')
			}
			data_len = int(dl)
			mut prev_off := spill_decode_i32_at(payload, off_start, 0)
			if prev_off != 0 {
				return errors.new_literal(err_corrupt_spill, .corrupt, 'non-zero initial spill offset')
			}
			for r in 0 .. rows {
				next_off := spill_decode_i32_at(payload, off_start, r + 1)
				if next_off < prev_off {
					return errors.new_literal(err_corrupt_spill, .corrupt, 'non-monotonic spill offset')
				}
				prev_off = next_off
			}
			if u64(prev_off) != u64(data_len) {
				return errors.new_literal(err_corrupt_spill, .corrupt, 'terminal spill offset mismatch')
			}
			if data_len > max_str_bytes {
				max_str_bytes = data_len
			}
		} else {
			elem_size := match kind {
				.bool_t, .i8_t, .u8_t { 1 }
				.i16_t, .u16_t { 2 }
				.i32_t, .u32_t, .f32_t { 4 }
				.i64_t, .u64_t, .f64_t { 8 }
				else {
					return errors.new_literal(err_corrupt_spill, .corrupt, 'unsupported spill field kind')
				}
			}
			dl := spill_read_u32_le(payload, mut pos)!
			if u64(dl) != u64(rows) * u64(elem_size) || u64(dl) > u64(payload.len - *pos) {
				return errors.new_literal(err_corrupt_spill, .corrupt, 'invalid fixed data length in spill')
			}
			data_len = int(dl)
		}
		data_start := *pos
		unsafe {
			*pos = *pos + data_len
		}

		spec := schema.FieldSpec{
			id:          fid
			name:        fname
			kind:        kind
			requirement: req
		}
		specs << spec
		decoded_cols << SpillDecodedCol{
			spec:       spec
			bm_start:   bm_start
			bm_len:     int(bm_len)
			off_start:  off_start
			off_count:  off_count
			data_start: data_start
			data_len:   data_len
		}
	}
	return max_str_bytes
}

fn spill_parse_header(payload []u8) !(int, int, string, int) {
	if payload.len < 14 {
		return errors.new_literal(err_corrupt_spill, .corrupt, 'spill payload too short')
	}
	for i in 0 .. 4 {
		if payload[i] != spill_magic[i] {
			return errors.new_literal(err_corrupt_spill, .corrupt, 'invalid spill magic')
		}
	}
	mut pos := alloc_slot[int]()!
	unsafe {
		*pos = 4
	}
	ver := spill_read_u16_le(payload, mut pos) or {
		free_slot(pos)
		return err
	}
	if ver != spill_version {
		free_slot(pos)
		return errors.new_literal(err_corrupt_spill, .corrupt, 'unsupported spill version')
	}
	rows_u32 := spill_read_u32_le(payload, mut pos) or {
		free_slot(pos)
		return err
	}
	cols_u32 := spill_read_u32_le(payload, mut pos) or {
		free_slot(pos)
		return err
	}
	if cols_u32 == 0 || cols_u32 > 4096 || rows_u32 > 10_000_000 {
		free_slot(pos)
		return errors.new_literal(err_corrupt_spill, .corrupt, 'spill dimensions out of bounds')
	}
	rows := int(rows_u32)
	cols := int(cols_u32)
	schema_name := spill_read_str_slice(payload, mut pos) or {
		free_slot(pos)
		return err
	}
	if schema_name == '' {
		free_slot(pos)
		return errors.new_literal(err_corrupt_spill, .corrupt, 'empty schema name in spill')
	}
	final_pos := unsafe { *pos }
	free_slot(pos)
	return rows, cols, schema_name, final_pos
}

// decode_batch_frame validates CRC32C, exact full-frame consumption, and inner bounds before allocating.
pub fn decode_batch_frame(frame []u8, max_frame_bytes u64, nan_policy columnar.NaNPolicy) !columnar.Batch {
	if max_frame_bytes == 0 || nan_policy == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid decode_batch_frame config')
	}
	if u64(frame.len) > max_frame_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'spill frame exceeds max_frame_bytes')
	}
	limits := codec.Limits{
		max_frame_bytes:   max_frame_bytes
		max_nesting_depth: 16
		max_elements:      1_000_000
		max_string_bytes:  max_frame_bytes
	}
	fv, consumed := codec.decode_frame(frame, .crc32c, limits) or {
		errors.destroy_error(err)
		return errors.new_literal(err_corrupt_spill, .corrupt, 'corrupt spill frame')
	}
	if consumed != frame.len {
		return errors.new_literal(err_corrupt_spill, .corrupt, 'trailing bytes after spill frame')
	}
	payload := fv.payload
	rows, cols, schema_name, pos_val := spill_parse_header(payload)!
	mut pos := alloc_slot[int]()!
	unsafe {
		*pos = pos_val
	}

	mut specs := []schema.FieldSpec{cap: cols}
	mut decoded_cols := []SpillDecodedCol{cap: cols}
	defer {
		free_slot(pos)
		if specs.cap > 0 {
			unsafe { specs.free() }
		}
		if decoded_cols.cap > 0 {
			unsafe { decoded_cols.free() }
		}
	}

	max_str_bytes := spill_parse_columns(payload, mut pos, rows, cols, mut specs, mut
		decoded_cols)!
	if unsafe { *pos } != payload.len {
		return errors.new_literal(err_corrupt_spill, .corrupt, 'trailing bytes inside spill payload')
	}

	mut s := alloc_slot[schema.Schema]()!
	unsafe {
		*s = schema.new_schema(schema_name, schema.SchemaVersion{ major: 1 }, specs,
			schema.SchemaLimits{
				max_fields:     cols + 8
				max_name_bytes: 256
			}) or {
			free_slot(s)
			errors.destroy_error(err)
			return errors.new_literal(err_corrupt_spill, .corrupt, 'invalid schema in spill')
		}
	}
	defer {
		s.destroy()
		free_slot(s)
	}
	max_rows_cfg := if rows > 0 { rows } else { 1 }
	mut bb := alloc_slot[columnar.BatchBuilder]()!
	unsafe {
		*bb = columnar.new_batch_builder(s, columnar.BatchConfig{
			max_rows:         max_rows_cfg
			max_string_bytes: u64(max_str_bytes)
			nan_policy:       nan_policy
		}) or {
			free_slot(bb)
			return err
		}
	}
	defer {
		bb.destroy()
		free_slot(bb)
	}
	for ci in 0 .. cols {
		spill_populate_column(mut bb, ci, decoded_cols[ci], payload, rows)!
	}
	res := bb.finish()!
	return res
}

fn spill_append_frame(mut dst [][]u8, f []u8) {
	if dst.len >= dst.cap {
		new_cap := if dst.cap == 0 { 8 } else { dst.cap * 2 }
		mut next := [][]u8{cap: new_cap}
		for item in dst {
			next << item
		}
		if dst.cap > 0 {
			unsafe { (&array(&dst)).free() }
		}
		unsafe {
			dst = next
		}
	}
	dst << f
}

fn spill_append_path(mut dst []string, p string) {
	if dst.len >= dst.cap {
		new_cap := if dst.cap == 0 { 8 } else { dst.cap * 2 }
		mut next := []string{cap: new_cap}
		for item in dst {
			next << item
		}
		if dst.cap > 0 {
			unsafe { (&array(&dst)).free() }
		}
		unsafe {
			dst = next
		}
	}
	dst << p
}

fn spill_append_u64(mut dst []u64, v u64) {
	if dst.len >= dst.cap {
		new_cap := if dst.cap == 0 { 8 } else { dst.cap * 2 }
		mut next := []u64{cap: new_cap}
		for item in dst {
			next << item
		}
		if dst.cap > 0 {
			unsafe { dst.free() }
		}
		unsafe {
			dst = next
		}
	}
	dst << v
}

fn (mut s SpillStore) spill_batch(batch &columnar.Batch) !int {
	if !s.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized spill store')
	}
	if s.closing {
		return errors.new_literal(err_closed, .closed, 'spill store is closing')
	}
	if s.policy == .forbid_spill {
		return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'spill forbidden by policy')
	}
	mut frame := encode_batch_frame(batch, s.max_bytes)!
	if s.used_bytes > s.max_bytes || u64(frame.len) > s.max_bytes - s.used_bytes {
		if frame.cap > 0 {
			unsafe { frame.free() }
		}
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'spill max_bytes exceeded')
	}
	idx := int(s.batch_count)
	if s.policy == .spill_memory_codec {
		s.used_bytes += u64(frame.len)
		s.batch_count++
		spill_append_frame(mut s.mem_frames, frame)
		return idx
	}
	// .spill_to_dir: exclusive create, write, close (checking close status) before publishing.
	path := '${s.dir}/qspill_${s.store_id}_${idx}.bin'
	wrc := spill_write_file_exclusive(path, frame)
	if wrc != 0 {
		if frame.cap > 0 {
			unsafe { frame.free() }
		}
		if wrc == -3 && !spill_unlink_path(path) {
			spill_append_path(mut s.orphan_paths, path)
		} else if path != '' {
			unsafe { path.free() }
		}
		if wrc == -1 {
			return errors.new_literal(err_invalid_config, .invalid_input, 'invalid spill file path')
		}
		return errors.new_literal(err_io_failed, .unavailable, 'failed to write spill file')
	}
	frame_bytes := u64(frame.len)
	if frame.cap > 0 {
		unsafe { frame.free() }
	}
	s.used_bytes += frame_bytes
	s.batch_count++
	spill_append_path(mut s.file_paths, path)
	spill_append_u64(mut s.file_sizes, frame_bytes)
	return idx
}

fn (s &SpillStore) read_batch(idx int, nan_policy columnar.NaNPolicy) !columnar.Batch {
	if !s.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized spill store')
	}
	if s.closing {
		return errors.new_literal(err_closed, .closed, 'spill store is closing')
	}
	if idx < 0 || u64(idx) >= s.batch_count {
		return errors.new_literal(err_invalid_config, .invalid_input, 'spill batch index out of bounds')
	}
	if s.policy == .spill_memory_codec {
		return decode_batch_frame(s.mem_frames[idx], s.max_bytes, nan_policy)
	}
	if s.policy == .spill_to_dir {
		path := s.file_paths[idx]
		raw := spill_read_file_bounded(path, s.max_bytes)!
		defer {
			if raw.cap > 0 {
				unsafe { raw.free() }
			}
		}
		return decode_batch_frame(raw, s.max_bytes, nan_policy)
	}
	return errors.new_literal(err_memory_budget_exceeded, .limit_exceeded, 'spill forbidden')
}

// spilled_batches returns the number of batches spilled into s.
pub fn (s &SpillStore) spilled_batches() u64 {
	return if s.initialized { s.batch_count } else { 0 }
}

// spilled_bytes returns total framed bytes currently spilled in s.
pub fn (s &SpillStore) spilled_bytes() u64 {
	return if s.initialized { s.used_bytes } else { 0 }
}

// close closes and unlinks any temporary spill files, reporting err_io_failed on unlink errors.
// Failed file paths are retained so close() can be retried; call destroy() for final teardown.
pub fn (mut s SpillStore) close() ! {
	if !s.initialized {
		return
	}
	for i in 0 .. s.mem_frames.len {
		if s.mem_frames[i].cap > 0 {
			unsafe { s.mem_frames[i].free() }
		}
	}
	if s.mem_frames.cap > 0 {
		unsafe { (&array(&s.mem_frames)).free() }
	}
	s.mem_frames = [][]u8{}
	mut failed := []string{cap: s.file_paths.len}
	mut failed_sizes := []u64{cap: s.file_paths.len}
	mut rem_bytes := u64(0)
	for i in 0 .. s.file_paths.len {
		p := s.file_paths[i]
		sz := if i < s.file_sizes.len { s.file_sizes[i] } else { u64(0) }
		if !spill_unlink_path(p) {
			failed << p
			failed_sizes << sz
			rem_bytes += sz
			continue
		}
		if p.len > 0 {
			unsafe { p.free() }
		}
	}
	if s.file_paths.cap > 0 {
		unsafe { (&array(&s.file_paths)).free() }
	}
	if s.file_sizes.cap > 0 {
		unsafe { s.file_sizes.free() }
	}
	mut failed_orphans := []string{cap: s.orphan_paths.len}
	for i in 0 .. s.orphan_paths.len {
		p := s.orphan_paths[i]
		if !spill_unlink_path(p) {
			failed_orphans << p
			continue
		}
		if p.len > 0 {
			unsafe { p.free() }
		}
	}
	if s.orphan_paths.cap > 0 {
		unsafe { (&array(&s.orphan_paths)).free() }
	}
	if failed.len > 0 || failed_orphans.len > 0 {
		s.file_paths = failed
		s.file_sizes = failed_sizes
		s.orphan_paths = failed_orphans
		s.batch_count = u64(failed.len)
		s.used_bytes = rem_bytes
		s.closing = true
		return errors.new_literal(err_io_failed, .unavailable, 'failed to unlink spill file')
	}
	if failed.cap > 0 {
		unsafe { (&array(&failed)).free() }
	}
	if failed_sizes.cap > 0 {
		unsafe { failed_sizes.free() }
	}
	if failed_orphans.cap > 0 {
		unsafe { (&array(&failed_orphans)).free() }
	}
	s.file_paths = []string{}
	s.file_sizes = []u64{}
	s.orphan_paths = []string{}
	if s.dir.len > 0 {
		unsafe { s.dir.free() }
	}
	s = SpillStore{}
}

// destroy releases memory frames and best-effort unlinks temporary spill files idempotently.
pub fn (mut s SpillStore) destroy() {
	if !s.initialized {
		return
	}
	s.close() or { errors.destroy_error(err) }
	if s.initialized {
		free_string_slice(mut s.file_paths)
		s.file_paths = []string{}
		if s.file_sizes.cap > 0 {
			unsafe { s.file_sizes.free() }
		}
		s.file_sizes = []u64{}
		free_string_slice(mut s.orphan_paths)
		s.orphan_paths = []string{}
		for i in 0 .. s.mem_frames.len {
			if s.mem_frames[i].cap > 0 {
				unsafe { s.mem_frames[i].free() }
			}
		}
		if s.mem_frames.cap > 0 {
			unsafe { (&array(&s.mem_frames)).free() }
		}
		s.mem_frames = [][]u8{}
		if s.dir.len > 0 {
			unsafe { s.dir.free() }
		}
		s = SpillStore{}
	}
}
