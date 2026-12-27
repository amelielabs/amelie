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

typedef struct Page       Page;
typedef struct PageHeader PageHeader;

enum
{
	PAGE_UNDEF,
	PAGE_HEAP_META,
	PAGE_HEAP,
	PAGE_FLAT_META,
	PAGE_FLAT
};

struct Page
{
	// 64 bytes (aligned by cache line)
	uint64_t data;

	Uuid     uuid;
	uint32_t id;

	uint8_t  type;
	uint8_t  compression;
	uint8_t  dirty:     1;
	uint8_t  free:      1;
	uint8_t  reference: 1;
	uint8_t  unused:    5;
	uint8_t  padding;

	// usage
	uint32_t size;
	uint32_t size_compressed;
	uint32_t position;
	uint32_t position_last;

	// location
	uint64_t file;
	uint32_t file_offset;
	uint32_t reserved;
} packed;

struct PageHeader
{
	uint32_t crc;
	uint32_t crc_data;
	Page     page;
};

uint64_t page_save(Page*, File*, uint64_t, uint32_t);
uint64_t page_read_header(PageHeader*, File*, uint64_t);
uint64_t page_read(PageHeader*, Page*, File*, uint64_t);

static inline void
page_allocate(Page* self, int size)
{
	// allocate page data
	assert(! self->data);
	auto prot = PROT_READ|PROT_WRITE;
	uint8_t* pointer = mmap(NULL, size, prot, MAP_PRIVATE|MAP_ANONYMOUS, -1, 0);
	if (unlikely(pointer == MAP_FAILED))
		error_system();
	self->data = (uint64_t)pointer;
	self->size = size;
}

static inline void
page_free(Page* self)
{
	if (self->data)
	{
		vfs_munmap((void*)self->data, self->size);
		self->data = 0;
		self->size = 0;
	}
}

always_inline static inline uint8_t*
page_at(Page* self, uint32_t offset)
{
	assert(self->data != 0);
	return (uint8_t*)self->data + offset;
}

always_inline static inline uintptr_t
page_end(Page* self)
{
	return (uintptr_t)self->data + self->position;
}
