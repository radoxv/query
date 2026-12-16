/*
 * radoxv/query — Apache Arrow C Stream Interface ABI Header
 *
 * Exact C99 layout matching the official Apache Arrow C Stream Interface spec:
 * https://arrow.apache.org/docs/format/CStreamInterface.html
 *
 * Invariants:
 * - Zero V runtime types and zero external linker dependencies.
 * - Release callbacks are invoked at most once and clear release to NULL.
 * - All C `int` return values are bridged through explicit `int32_t`.
 */

#ifndef RADOXV_QUERY_ARROW_STREAM_ABI_H
#define RADOXV_QUERY_ARROW_STREAM_ABI_H

#include <errno.h>
#include <stdint.h>
#include <stddef.h>
#include <stdlib.h>
#include <string.h>

#ifdef __cplusplus
extern "C" {
#endif

#ifndef ARROW_C_DATA_INTERFACE
#define ARROW_C_DATA_INTERFACE

#define ARROW_FLAG_DICTIONARY_ORDERED 1
#define ARROW_FLAG_NULLABLE 2
#define ARROW_FLAG_MAP_KEYS_SORTED 4

struct ArrowSchema {
	const char* format;
	const char* name;
	const char* metadata;
	int64_t flags;
	int64_t n_children;
	struct ArrowSchema** children;
	struct ArrowSchema* dictionary;
	void (*release)(struct ArrowSchema*);
	void* private_data;
};

struct ArrowArray {
	int64_t length;
	int64_t null_count;
	int64_t offset;
	int64_t n_buffers;
	int64_t n_children;
	const void** buffers;
	struct ArrowArray** children;
	struct ArrowArray* dictionary;
	void (*release)(struct ArrowArray*);
	void* private_data;
};

#endif /* ARROW_C_DATA_INTERFACE */

#ifndef ARROW_C_STREAM_INTERFACE
#define ARROW_C_STREAM_INTERFACE

struct ArrowArrayStream {
	int (*get_schema)(struct ArrowArrayStream*, struct ArrowSchema* out);
	int (*get_next)(struct ArrowArrayStream*, struct ArrowArray* out);
	const char* (*get_last_error)(struct ArrowArrayStream*);
	void (*release)(struct ArrowArrayStream*);
	void* private_data;
};

#endif /* ARROW_C_STREAM_INTERFACE */

typedef int (*QueryArrowStreamGetSchemaFn)(struct ArrowArrayStream*, struct ArrowSchema*);
typedef int (*QueryArrowStreamGetNextFn)(struct ArrowArrayStream*, struct ArrowArray*);
typedef const char* (*QueryArrowStreamGetLastErrorFn)(struct ArrowArrayStream*);
typedef void (*QueryArrowStreamReleaseFn)(struct ArrowArrayStream*);

static inline int32_t query_arrow_stream_is_nil(const struct ArrowArrayStream* s) {
	return s == NULL ? 1 : 0;
}

static inline int32_t query_arrow_stream_is_released(const struct ArrowArrayStream* s) {
	return (s == NULL || s->release == NULL) ? 1 : 0;
}

static inline int32_t query_arrow_stream_has_callbacks(const struct ArrowArrayStream* s) {
	return (s != NULL && s->get_schema != NULL && s->get_next != NULL && s->release != NULL) ? 1 : 0;
}

static inline void query_arrow_stream_set_callbacks(
	struct ArrowArrayStream* s,
	QueryArrowStreamGetSchemaFn get_schema,
	QueryArrowStreamGetNextFn get_next,
	QueryArrowStreamGetLastErrorFn get_last_error,
	QueryArrowStreamReleaseFn release,
	void* private_data
) {
	if (s == NULL) {
		return;
	}
	s->get_schema = get_schema;
	s->get_next = get_next;
	s->get_last_error = get_last_error;
	s->release = release;
	s->private_data = private_data;
}

static inline void query_arrow_stream_clear_release(struct ArrowArrayStream* s) {
	if (s != NULL) {
		s->release = NULL;
		s->private_data = NULL;
	}
}

static inline void query_arrow_stream_release(struct ArrowArrayStream* s) {
	if (s != NULL && s->release != NULL) {
		QueryArrowStreamReleaseFn fn = s->release;
		fn(s);
		s->release = NULL;
	}
}

static inline void query_arrow_stream_move(
	struct ArrowArrayStream* dst,
	struct ArrowArrayStream* src
) {
	if (dst == NULL || src == NULL || dst == src) {
		return;
	}
	*dst = *src;
	src->release = NULL;
	src->private_data = NULL;
}

static inline void query_arrow_stream_zero_schema(struct ArrowSchema* out) {
	if (out != NULL) {
		memset(out, 0, sizeof(struct ArrowSchema));
	}
}

static inline void query_arrow_stream_zero_array(struct ArrowArray* out) {
	if (out != NULL) {
		memset(out, 0, sizeof(struct ArrowArray));
	}
}

static inline int32_t query_arrow_stream_schema_is_released(const struct ArrowSchema* s) {
	return (s == NULL || s->release == NULL) ? 1 : 0;
}

static inline int32_t query_arrow_stream_array_is_released(const struct ArrowArray* a) {
	return (a == NULL || a->release == NULL) ? 1 : 0;
}

static inline int32_t query_arrow_stream_call_get_schema(
	struct ArrowArrayStream* s,
	struct ArrowSchema* out
) {
	if (s == NULL || s->release == NULL || s->get_schema == NULL || out == NULL) {
		return (int32_t)EINVAL;
	}
	memset(out, 0, sizeof(struct ArrowSchema));
	return (int32_t)s->get_schema(s, out);
}

static inline int32_t query_arrow_stream_call_get_next(
	struct ArrowArrayStream* s,
	struct ArrowArray* out
) {
	if (s == NULL || s->release == NULL || s->get_next == NULL || out == NULL) {
		return (int32_t)EINVAL;
	}
	memset(out, 0, sizeof(struct ArrowArray));
	return (int32_t)s->get_next(s, out);
}

static inline const char* query_arrow_stream_call_get_last_error(
	struct ArrowArrayStream* s
) {
	if (s == NULL || s->release == NULL || s->get_last_error == NULL) {
		return NULL;
	}
	return s->get_last_error(s);
}

static inline struct ArrowArrayStream* query_arrow_stream_alloc(void) {
	return (struct ArrowArrayStream*)calloc(1, sizeof(struct ArrowArrayStream));
}

static inline void* query_arrow_stream_alloc_block(size_t sz) {
	return calloc(1, sz);
}

static inline void query_arrow_stream_free(void* ptr) {
	free(ptr);
}

static inline char* query_arrow_stream_alloc_cstr(const char* src, int64_t len) {
	if (len < 0 || (uint64_t)len >= (uint64_t)SIZE_MAX) {
		return NULL;
	}
	char* dst = (char*)calloc((size_t)len + 1, 1);
	if (dst != NULL && src != NULL && len > 0) {
		memcpy(dst, src, (size_t)len);
	}
	return dst;
}

static inline int64_t query_arrow_stream_cstr_len(const char* s) {
	return s == NULL ? 0 : (int64_t)strlen(s);
}

static inline void query_arrow_stream_move_schema(
	struct ArrowSchema* dst,
	struct ArrowSchema* src
) {
	if (dst == NULL || src == NULL || dst == src) {
		return;
	}
	*dst = *src;
	src->release = NULL;
	src->private_data = NULL;
}

#ifdef __cplusplus
}
#endif

#endif /* RADOXV_QUERY_ARROW_STREAM_ABI_H */
