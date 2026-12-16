/*
 * radoxv/query — Apache Arrow C Data Interface ABI Header
 *
 * Exact C99 layout matching the official Apache Arrow C Data Interface spec:
 * https://arrow.apache.org/docs/format/CDataInterface.html
 *
 * Invariants:
 * - Zero V runtime types and zero external linker dependencies.
 * - Release callbacks are invoked at most once and clear the release pointer
 *   to NULL (strictly idempotent).
 */

#ifndef RADOXV_QUERY_ARROW_ABI_H
#define RADOXV_QUERY_ARROW_ABI_H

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

typedef void (*QueryArrowReleaseSchemaFn)(struct ArrowSchema*);
typedef void (*QueryArrowReleaseArrayFn)(struct ArrowArray*);

static inline int32_t query_arrow_schema_is_nil(const struct ArrowSchema* s) {
	return s == NULL ? 1 : 0;
}

static inline int32_t query_arrow_array_is_nil(const struct ArrowArray* a) {
	return a == NULL ? 1 : 0;
}

static inline int32_t query_arrow_schema_is_released(const struct ArrowSchema* s) {
	return (s == NULL || s->release == NULL) ? 1 : 0;
}

static inline int32_t query_arrow_array_is_released(const struct ArrowArray* a) {
	return (a == NULL || a->release == NULL) ? 1 : 0;
}

static inline void query_arrow_release_schema(struct ArrowSchema* s) {
	if (s != NULL && s->release != NULL) {
		QueryArrowReleaseSchemaFn fn = s->release;
		fn(s);
		s->release = NULL;
	}
}

static inline void query_arrow_release_array(struct ArrowArray* a) {
	if (a != NULL && a->release != NULL) {
		QueryArrowReleaseArrayFn fn = a->release;
		fn(a);
		a->release = NULL;
	}
}

static inline void query_arrow_set_schema_release(
	struct ArrowSchema* s,
	QueryArrowReleaseSchemaFn fn
) {
	if (s != NULL) {
		s->release = fn;
	}
}

static inline void query_arrow_set_array_release(
	struct ArrowArray* a,
	QueryArrowReleaseArrayFn fn
) {
	if (a != NULL) {
		a->release = fn;
	}
}

static inline void query_arrow_move_schema(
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

static inline void query_arrow_move_array(
	struct ArrowArray* dst,
	struct ArrowArray* src
) {
	if (dst == NULL || src == NULL || dst == src) {
		return;
	}
	*dst = *src;
	src->release = NULL;
	src->private_data = NULL;
}

static inline int32_t query_arrow_buffers_is_nil(const struct ArrowArray* a) {
	return (a == NULL || a->buffers == NULL) ? 1 : 0;
}

static inline void** query_arrow_alloc_buffers(int64_t n) {
	if (n <= 0 || (uint64_t)n > (uint64_t)(SIZE_MAX / sizeof(const void*))) {
		return NULL;
	}
	return (void**)calloc((size_t)n, sizeof(const void*));
}

static inline void query_arrow_assign_buffers(struct ArrowArray* a, void** bufs, int64_t n) {
	if (a != NULL) {
		a->buffers = (const void**)bufs;
		a->n_buffers = n;
	}
}

static inline void query_arrow_set_buffer_at(struct ArrowArray* a, int64_t idx, const void* ptr) {
	if (a != NULL && a->buffers != NULL && idx >= 0 && idx < a->n_buffers) {
		((const void**)a->buffers)[idx] = ptr;
	}
}

static inline const void* query_arrow_buffer_at(const struct ArrowArray* a, int64_t idx) {
	if (a == NULL || a->buffers == NULL || idx < 0 || idx >= a->n_buffers) {
		return NULL;
	}
	return a->buffers[idx];
}

static inline struct ArrowSchema** query_arrow_alloc_schema_children(int64_t n) {
	if (n <= 0 || (uint64_t)n > (uint64_t)(SIZE_MAX / sizeof(struct ArrowSchema*))) {
		return NULL;
	}
	return (struct ArrowSchema**)calloc((size_t)n, sizeof(struct ArrowSchema*));
}

static inline void query_arrow_set_schema_child_at(
	struct ArrowSchema* parent,
	int64_t idx,
	struct ArrowSchema* child
) {
	if (parent != NULL && parent->children != NULL && idx >= 0 && idx < parent->n_children) {
		parent->children[idx] = child;
	}
}

static inline struct ArrowSchema* query_arrow_schema_child_at(
	const struct ArrowSchema* s,
	int64_t idx
) {
	if (s == NULL || s->children == NULL || idx < 0 || idx >= s->n_children) {
		return NULL;
	}
	return s->children[idx];
}

static inline struct ArrowArray** query_arrow_alloc_array_children(int64_t n) {
	if (n <= 0 || (uint64_t)n > (uint64_t)(SIZE_MAX / sizeof(struct ArrowArray*))) {
		return NULL;
	}
	return (struct ArrowArray**)calloc((size_t)n, sizeof(struct ArrowArray*));
}

static inline void query_arrow_set_array_child_at(
	struct ArrowArray* parent,
	int64_t idx,
	struct ArrowArray* child
) {
	if (parent != NULL && parent->children != NULL && idx >= 0 && idx < parent->n_children) {
		parent->children[idx] = child;
	}
}

static inline struct ArrowArray* query_arrow_array_child_at(
	const struct ArrowArray* a,
	int64_t idx
) {
	if (a == NULL || a->children == NULL || idx < 0 || idx >= a->n_children) {
		return NULL;
	}
	return a->children[idx];
}

static inline struct ArrowSchema* query_arrow_alloc_schema(void) {
	return (struct ArrowSchema*)calloc(1, sizeof(struct ArrowSchema));
}

static inline struct ArrowArray* query_arrow_alloc_array(void) {
	return (struct ArrowArray*)calloc(1, sizeof(struct ArrowArray));
}

static inline void query_arrow_free(void* ptr) {
	free(ptr);
}

static inline char* query_arrow_alloc_cstr(const char* src, int64_t len) {
	if (len < 0 || (uint64_t)len >= (uint64_t)SIZE_MAX) {
		return NULL;
	}
	char* dst = (char*)calloc((size_t)len + 1, 1);
	if (dst != NULL && src != NULL && len > 0) {
		memcpy(dst, src, (size_t)len);
	}
	return dst;
}

static inline int64_t query_arrow_cstr_len(const char* s) {
	return s == NULL ? 0 : (int64_t)strlen(s);
}

static inline void* query_arrow_alloc_block(size_t sz) {
	return calloc(1, sz);
}

static inline void query_arrow_free_buffers(struct ArrowArray* a) {
	if (a != NULL && a->buffers != NULL) {
		free((void*)a->buffers);
		a->buffers = NULL;
		a->n_buffers = 0;
	}
}

#ifdef __cplusplus
}
#endif

#endif /* RADOXV_QUERY_ARROW_ABI_H */
