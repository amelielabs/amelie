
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

#include <amelie_runtime>
#include <amelie_type.h>
#include <amelie_page.h>
#include <amelie_archive.h>
#include <amelie_flat.h>
#include <amelie_heap.h>
#include <amelie_index.h>

static void
index_hash_create(Index* self)
{
	auto hash = &index_hash_of(self)->hash;
	auto size = self->config->size;
	if (! size)
		size = 256;
	hash_create(hash, &self->config->keys.comparable, size);
}

static void
index_hash_free(Index* self)
{
	auto hash = &index_hash_of(self)->hash;
	hash_free(hash);
	am_free(self);
}

hot static bool
index_hash_upsert(Index* self, Row* row, Iterator* it)
{
	auto hash = &index_hash_of(self)->hash;

	// upsert
	uint64_t pos = 0;
	auto exists = hash_get_or_set(hash, row, &pos);

	// set iterator
	auto hash_it = index_hash_iterator_of(it);
	hash_iterator_open_at(&hash_it->iterator, pos);
	it->current = hash_iterator_at(&hash_it->iterator);
	return exists;
}

hot static Row*
index_hash_replace(Index* self, Row* row, Iterator* it)
{
	auto hash = &index_hash_of(self)->hash;

	// replace by key
	if (! it)
		return hash_set(hash, row);

	// replace by iterator
	auto hash_it = index_hash_iterator_of(it);
	auto prev = hash_iterator_replace(&hash_it->iterator, row);
	it->current = hash_iterator_at(&hash_it->iterator);
	return prev;
}

hot static Row*
index_hash_delete(Index* self, Row* row, Iterator* it)
{
	auto hash = &index_hash_of(self)->hash;

	// delete by key
	if (! it)
		return hash_delete(hash, row);

	// delete by iterator
	auto hash_it = index_hash_iterator_of(it);
	auto prev = hash_iterator_delete(&hash_it->iterator);
	it->current = hash_iterator_at(&hash_it->iterator);
	return prev;
}

static void
index_hash_truncate(Index* self)
{
	auto hash = &index_hash_of(self)->hash;
	auto comparable = hash->comparable;
	hash_free(hash);
	auto size = self->config->size;
	if (! size)
		size = 256;
	hash_create(hash, comparable, size);
}

hot static Iterator*
index_hash_iterator(Index* self)
{
	return index_hash_iterator_allocate(index_hash_of(self));
}

Index*
index_hash_allocate(IndexConfig* config, void* arg)
{
	auto self = (IndexHash*)am_malloc(sizeof(IndexHash));
	index_init(&self->index, config, arg);
	hash_init(&self->hash);

	auto iface = &self->index.iface;
	iface->create   = index_hash_create;
	iface->free     = index_hash_free;
	iface->upsert   = index_hash_upsert;
	iface->replace  = index_hash_replace;
	iface->delete   = index_hash_delete;
	iface->truncate = index_hash_truncate;
	iface->iterator = index_hash_iterator;
	return &self->index;
}

uint64_t
index_hash_size(IndexConfig* config)
{
	auto size = config->size;
	if (! size)
		size = 256;
	return sizeof(Row*) * size;
}
