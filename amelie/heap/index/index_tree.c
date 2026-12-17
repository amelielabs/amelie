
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
index_tree_create(Index* self)
{
	unused(self);
	// does nothing
}

static void
index_tree_free(Index* self)
{
	self->iface.truncate(self);
	am_free(self);
}

hot static bool
index_tree_upsert(Index* self, Row* row, Iterator* it)
{
	auto tree = &index_tree_of(self)->tree;

	// insert or get
	TreePos pos;
	auto exists = tree_upsert(tree, &pos, row);

	// set iterator
	auto tree_it = index_tree_iterator_of(it);
	tree_iterator_open_at(&tree_it->iterator, &pos);
	it->current = tree_iterator_at(&tree_it->iterator);
	return exists;
}

hot static Row*
index_tree_replace(Index* self, Row* row, Iterator* it)
{
	auto tree = &index_tree_of(self)->tree;

	// replace by key
	if (! it)
		return tree_replace(tree, row);

	// replace by iterator
	auto tree_it = index_tree_iterator_of(it);
	auto prev = tree_iterator_replace(&tree_it->iterator, row);
	it->current = tree_iterator_at(&tree_it->iterator);
	return prev;
}

hot static Row*
index_tree_delete(Index* self, Row* row, Iterator* it)
{
	auto tree = &index_tree_of(self)->tree;

	// delete by key
	if (! it)
		return tree_delete_by(tree, row);

	// delete by iterator
	auto tree_it = index_tree_iterator_of(it);
	auto prev = tree_iterator_delete(&tree_it->iterator);
	it->current = tree_iterator_at(&tree_it->iterator);
	return prev;
}

static void
index_tree_truncate(Index* self)
{
	auto tree = &index_tree_of(self)->tree;
	tree_free(tree);
}

hot static Iterator*
index_tree_iterator(Index* self)
{
	return index_tree_iterator_allocate(index_tree_of(self));
}

Index*
index_tree_allocate(IndexConfig* config, void* arg)
{
	auto self = (IndexTree*)am_malloc(sizeof(IndexTree));
	index_init(&self->index, config, arg);
	tree_init(&self->tree, 512, 256, &config->keys.comparable);

	auto iface = &self->index.iface;
	iface->create   = index_tree_create;
	iface->free     = index_tree_free;
	iface->upsert   = index_tree_upsert;
	iface->replace  = index_tree_replace;
	iface->delete   = index_tree_delete;
	iface->truncate = index_tree_truncate;
	iface->iterator = index_tree_iterator;
	return &self->index;
}
