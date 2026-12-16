module columnar

import base.errors

struct MetaKeySpan {
	off int
	len int
}

struct ParsedArrowFieldId {
	id    u32
	found bool
}

fn format_u32_decimal_into(val u32, mut dst [16]u8) (int, int) {
	if val == 0 {
		dst[15] = `0`
		return 15, 1
	}
	mut pos := 16
	mut x := val
	for x > 0 {
		pos--
		dst[pos] = u8(`0` + (x % 10))
		x /= 10
	}
	return pos, 16 - pos
}

fn parse_positive_u32_ascii(base &u8, off int, length int) !u32 {
	if length <= 0 || length > 10 {
		return errors.new_literal(err_arrow_abi, .corrupt, 'invalid field_id metadata value length')
	}
	first := unsafe { base[off] }
	if first < `1` || first > `9` {
		return errors.new_literal(err_arrow_abi, .corrupt, 'field_id metadata must be canonical positive decimal')
	}
	mut acc := u64(0)
	for i := 0; i < length; i++ {
		ch := unsafe { base[off + i] }
		if ch < `0` || ch > `9` {
			return errors.new_literal(err_arrow_abi, .corrupt, 'non-digit in field_id metadata')
		}
		acc = acc * 10 + u64(ch - `0`)
		if acc > u64(max_u32) {
			return errors.new_literal(err_arrow_abi, .corrupt, 'field_id metadata overflows u32')
		}
	}
	if acc == 0 {
		return errors.new_literal(err_arrow_abi, .corrupt, 'field_id metadata cannot be zero')
	}
	return u32(acc)
}

@[inline]
fn write_i32_native(dst &u8, byte_off int, val i32) {
	unsafe {
		vmemcpy(voidptr(u64(dst) + u64(byte_off)), &val, 4)
	}
}

@[inline]
fn read_i32_byte_off(base &u8, byte_off int) i32 {
	mut val := i32(0)
	unsafe {
		vmemcpy(&val, voidptr(u64(base) + u64(byte_off)), 4)
	}
	return val
}

fn meta_bytes_equal(base &u8, off_a int, len_a int, off_b int, len_b int) bool {
	if len_a != len_b {
		return false
	}
	for i := 0; i < len_a; i++ {
		if unsafe { base[off_a + i] != base[off_b + i] } {
			return false
		}
	}
	return true
}

fn meta_bytes_equal_str(base &u8, off int, length int, target string) bool {
	if length != target.len {
		return false
	}
	for i := 0; i < length; i++ {
		if unsafe { base[off + i] } != target[i] {
			return false
		}
	}
	return true
}

// encode_field_id_metadata_c allocates a C-heap Arrow C Data Interface binary metadata
// buffer encoding the single key-value pair (radoxv.field_id.v1, "<field_id>").
// Caller releases with C.query_arrow_free (handled by release_exported_child_schema).
fn encode_field_id_metadata_c(field_id u32) !&char {
	if field_id == 0 {
		return errors.new_literal(err_schema_invalid, .invalid_input, 'field_id must be > 0')
	}
	mut digits := [16]u8{}
	dstart, dlen := format_u32_decimal_into(field_id, mut digits)
	key := arrow_field_id_metadata_key
	klen := key.len
	total := 4 + 4 + klen + 4 + dlen
	raw := C.query_arrow_alloc_block(uint(total))
	if raw == unsafe { nil } {
		return errors.new_literal(err_limit_exceeded, .unavailable, 'arrow metadata allocation failed')
	}
	dst := unsafe { &u8(raw) }
	write_i32_native(dst, 0, i32(1))
	write_i32_native(dst, 4, i32(klen))
	unsafe {
		vmemcpy(voidptr(u64(dst) + 8), key.str, klen)
	}
	voff := 8 + klen
	write_i32_native(dst, voff, i32(dlen))
	unsafe {
		vmemcpy(voidptr(u64(dst) + u64(voff + 4)), &digits[dstart], dlen)
	}
	return unsafe { &char(raw) }
}

// parse_arrow_field_id_metadata parses an Apache Arrow C Data Interface binary
// ArrowSchema.metadata buffer looking for radoxv.field_id.v1.
//
// Precondition (trusted-buffer boundary): ArrowSchema.metadata has no external
// byte-length field in the C ABI; meta must be NULL or point to a trusted, live
// in-process Arrow metadata buffer. max_pairs and max_bytes guard well-formed
// buffers against excessive allocation/work and reject malformed negative/overflow
// lengths and duplicate keys fail-closed.
fn parse_arrow_field_id_metadata(meta &char, max_pairs int, max_bytes int) !ParsedArrowFieldId {
	if max_pairs <= 0 || max_bytes <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'metadata limits must be positive')
	}
	if meta == unsafe { nil } {
		return ParsedArrowFieldId{
			id:    0
			found: false
		}
	}
	if max_bytes < 4 {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'arrow metadata exceeds max_metadata_bytes')
	}
	base := unsafe { &u8(voidptr(meta)) }
	n_pairs := read_i32_byte_off(base, 0)
	if n_pairs < 0 {
		return errors.new_literal(err_arrow_abi, .corrupt, 'negative arrow metadata pair count')
	}
	if int(n_pairs) > max_pairs {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'arrow metadata pair count exceeds max_metadata_pairs')
	}
	if n_pairs == 0 {
		return ParsedArrowFieldId{
			id:    0
			found: false
		}
	}
	if i64(n_pairs) > (i64(max_bytes) - 4) / 8 {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'arrow metadata exceeds max_metadata_bytes')
	}
	mut seen := []MetaKeySpan{cap: int(n_pairs)}
	defer {
		if seen.cap > 0 {
			unsafe { seen.free() }
		}
	}
	mut off := i64(4)
	limit64 := i64(max_bytes)
	mut found := false
	mut found_id := u32(0)

	for _ in 0 .. int(n_pairs) {
		if off > limit64 - 4 {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'arrow metadata exceeds max_metadata_bytes')
		}
		klen := read_i32_byte_off(base, int(off))
		if klen < 0 {
			return errors.new_literal(err_arrow_abi, .corrupt, 'negative arrow metadata key length')
		}
		off += 4
		if i64(klen) > limit64 - off {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'arrow metadata key exceeds max_metadata_bytes')
		}
		k_off := int(off)
		off += i64(klen)

		if off > limit64 - 4 {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'arrow metadata exceeds max_metadata_bytes')
		}
		vlen := read_i32_byte_off(base, int(off))
		if vlen < 0 {
			return errors.new_literal(err_arrow_abi, .corrupt, 'negative arrow metadata value length')
		}
		off += 4
		if i64(vlen) > limit64 - off {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'arrow metadata value exceeds max_metadata_bytes')
		}
		v_off := int(off)
		off += i64(vlen)

		for prev in seen {
			if meta_bytes_equal(base, prev.off, prev.len, k_off, int(klen)) {
				return errors.new_literal(err_arrow_abi, .corrupt, 'duplicate key in arrow metadata')
			}
		}
		seen << MetaKeySpan{
			off: k_off
			len: int(klen)
		}

		if meta_bytes_equal_str(base, k_off, int(klen), arrow_field_id_metadata_key) {
			found_id = parse_positive_u32_ascii(base, v_off, int(vlen))!
			found = true
		}
	}
	return ParsedArrowFieldId{
		id:    found_id
		found: found
	}
}

// encode_arrow_field_id_metadata encodes a single (radoxv.field_id.v1, "<field_id>")
// Apache Arrow binary metadata payload into an owned []u8 buffer.
pub fn encode_arrow_field_id_metadata(field_id u32) ![]u8 {
	if field_id == 0 {
		return errors.new_literal(err_schema_invalid, .invalid_input, 'field_id must be > 0')
	}
	mut digits := [16]u8{}
	dstart, dlen := format_u32_decimal_into(field_id, mut digits)
	key := arrow_field_id_metadata_key
	klen := key.len
	total := 4 + 4 + klen + 4 + dlen
	mut out := []u8{len: total, cap: total}
	dst := unsafe { &u8(out.data) }
	write_i32_native(dst, 0, i32(1))
	write_i32_native(dst, 4, i32(klen))
	unsafe {
		vmemcpy(voidptr(u64(dst) + 8), key.str, klen)
	}
	voff := 8 + klen
	write_i32_native(dst, voff, i32(dlen))
	unsafe {
		vmemcpy(voidptr(u64(dst) + u64(voff + 4)), &digits[dstart], dlen)
	}
	return out
}

// decode_arrow_field_id_metadata validates and decodes radoxv.field_id.v1 from a
// length-bounded binary Arrow metadata buffer, rejecting truncated or trailing bytes.
pub fn decode_arrow_field_id_metadata(buf []u8, max_pairs int, max_bytes int) !(u32, bool) {
	if max_pairs <= 0 || max_bytes <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'metadata limits must be positive')
	}
	if buf.len == 0 {
		return u32(0), false
	}
	if buf.len > max_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'arrow metadata exceeds max_metadata_bytes')
	}
	if buf.len < 4 {
		return errors.new_literal(err_arrow_abi, .corrupt, 'truncated arrow metadata header')
	}
	base := unsafe { &u8(buf.data) }
	n_pairs := read_i32_byte_off(base, 0)
	if n_pairs < 0 {
		return errors.new_literal(err_arrow_abi, .corrupt, 'negative arrow metadata pair count')
	}
	if int(n_pairs) > max_pairs {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'arrow metadata pair count exceeds max_metadata_pairs')
	}
	if i64(n_pairs) > (i64(buf.len) - 4) / 8 {
		return errors.new_literal(err_arrow_abi, .corrupt, 'truncated arrow metadata entries')
	}
	mut off := i64(4)
	limit64 := i64(buf.len)
	for _ in 0 .. int(n_pairs) {
		if off > limit64 - 4 {
			return errors.new_literal(err_arrow_abi, .corrupt, 'truncated arrow metadata key length')
		}
		klen := read_i32_byte_off(base, int(off))
		if klen < 0 {
			return errors.new_literal(err_arrow_abi, .corrupt, 'negative arrow metadata key length')
		}
		off += 4
		if i64(klen) > limit64 - off {
			return errors.new_literal(err_arrow_abi, .corrupt, 'truncated arrow metadata key bytes')
		}
		off += i64(klen)
		if off > limit64 - 4 {
			return errors.new_literal(err_arrow_abi, .corrupt, 'truncated arrow metadata value length')
		}
		vlen := read_i32_byte_off(base, int(off))
		if vlen < 0 {
			return errors.new_literal(err_arrow_abi, .corrupt, 'negative arrow metadata value length')
		}
		off += 4
		if i64(vlen) > limit64 - off {
			return errors.new_literal(err_arrow_abi, .corrupt, 'truncated arrow metadata value bytes')
		}
		off += i64(vlen)
	}
	if off != limit64 {
		return errors.new_literal(err_arrow_abi, .corrupt, 'trailing bytes in arrow metadata')
	}
	parsed := parse_arrow_field_id_metadata(unsafe { &char(buf.data) }, max_pairs, buf.len)!
	return parsed.id, parsed.found
}
