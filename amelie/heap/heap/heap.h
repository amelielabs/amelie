#pragma once

//
// amelie.
//
// Real-Time SQL OLTP Database.
//
// Copyright (c) 2024 Dmitry Simonenko.
// Copyright (c) 2024 Amelie Labs.
//
// AGPL-3.0 Licensed.
//

typedef struct HeapBucket HeapBucket;
typedef struct HeapHeader HeapHeader;
typedef struct Heap       Heap;

struct HeapBucket
{
	// 8 bytes
	uint64_t size:        16;
	uint64_t list:        22;
	uint64_t list_offset: 16;
	uint64_t id:           8;
	uint64_t unused:       2;
} packed;

struct HeapHeader
{
	uint64_t   free[4];
	uint32_t   used_count;
	uint64_t   used;
	HeapBucket buckets[];
} packed;

struct Heap
{
	HeapBucket* buckets;
	HeapHeader* header;
	Pages       pages;
};

always_inline static inline Row*
heap_at(Heap* self, int page, int offset)
{
	return (Row*)pages_pointer_of(&self->pages, page, offset);
}

always_inline static inline Page*
heap_page_of(Heap* self, Row* row)
{
	return pages_get(&self->pages, row->page);
}

Heap* heap_allocate(PageMgr*, Retention*, Uuid*);
void  heap_free(Heap*);
void  heap_open(Heap*);
Row*  heap_add(Heap*, int);
void  heap_remove(Heap*, Row*);
