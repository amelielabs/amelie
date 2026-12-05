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

typedef struct BusPage BusPage;

struct BusPage
{
	uint32_t size;
	uint32_t position;
	Action*  last;
	uint32_t refs;
	BusPage* next;
	uint8_t  data[];
};

static inline BusPage*
bus_page_allocate(uint32_t size)
{
	auto prot = PROT_READ|PROT_WRITE;
	uint8_t* pointer = mmap(NULL, size, prot, MAP_PRIVATE|MAP_ANONYMOUS, -1, 0);
	if (unlikely(pointer == MAP_FAILED))
		return NULL;

	if (size == 2 * 1024 * 1024)
		madvise(pointer, size, MADV_HUGEPAGE);

	auto page = (BusPage*)(pointer);
	page->size     = size;
	page->position = sizeof(BusPage);
	page->refs     = 0;
	page->last     = NULL;
	page->next     = NULL;
	return page;
}

static inline void
bus_page_free(BusPage* self)
{
	vfs_munmap(self, self->size);
}

always_inline static inline void
bus_page_ref(BusPage* self)
{
	self->refs++;
}

always_inline static inline void
bus_page_unref(BusPage* self)
{
	self->refs--;
}
