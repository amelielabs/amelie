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

typedef struct PageArena PageArena;

struct PageArena
{
	int        count;
	int        capacity;
	PageArena* next;
	Page       list[];
};

static inline PageArena*
page_arena_allocate(int capacity)
{
	auto     prot    = PROT_READ|PROT_WRITE;
	auto     size    = sizeof(PageArena) + sizeof(Page) * capacity;
	uint8_t* pointer = mmap(NULL, size, prot, MAP_PRIVATE|MAP_ANONYMOUS, -1, 0);
	if (unlikely(pointer == MAP_FAILED))
		error_system();

	auto self = (PageArena*)pointer;
	self->count    = 0;
	self->capacity = capacity;
	self->next     = NULL;
	return self;
}

static inline void
page_arena_free(PageArena* self)
{
	for (auto i = 0; i < self->count; i++)
		page_free(&self->list[i]);

	auto size = sizeof(PageArena) + sizeof(Page) * self->capacity;
	vfs_munmap(self, size);
}
