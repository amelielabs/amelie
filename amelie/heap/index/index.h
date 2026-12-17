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

typedef struct IndexIf IndexIf;
typedef struct Index   Index;

struct IndexIf
{
	void      (*create)(Index*);
	void      (*free)(Index*);
	bool      (*upsert)(Index*, Row*, Iterator*);
	Row*      (*replace)(Index*, Row*, Iterator*);
	Row*      (*delete)(Index*, Row*, Iterator*);
	void      (*truncate)(Index*);
	Iterator* (*iterator)(Index*);
};

struct Index
{
	IndexIf      iface;
	void*        iface_arg;
	IndexConfig* config;
	Index*       next;
};

static inline void
index_init(Index* self, IndexConfig* config, void* arg)
{
	memset(self, 0, sizeof(*self));
	self->config    = config;
	self->iface_arg = arg;
	self->next      = NULL;
}

static inline void
index_create(Index* self)
{
	self->iface.create(self);
}

static inline void
index_free(Index* self)
{
	self->iface.free(self);
}

static inline bool
index_upsert(Index* self, Row* row, Iterator* it)
{
	return self->iface.upsert(self, row, it);
}

static inline Row*
index_replace(Index* self, Row* row, Iterator* it)
{
	return self->iface.replace(self, row, it);
}

static inline Row*
index_delete(Index* self, Row* row, Iterator* it)
{
	return self->iface.delete(self, row, it);
}

static inline void
index_truncate(Index* self)
{
	self->iface.truncate(self);
}

static inline Iterator*
index_iterator(Index* self)
{
	return self->iface.iterator(self);
}

static inline Keys*
index_keys(Index* self)
{
	return &self->config->keys;
}
