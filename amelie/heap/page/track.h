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

typedef struct Track Track;

struct Track
{
	Hashtable ht;
};

static inline void
track_init(Track* self)
{
	hashtable_init(&self->ht);
}

static inline void
track_free(Track* self)
{
	hashtable_free(&self->ht);
}

static inline void
track_add(Track* self, Pages* pages)
{
	// add relation to the hash table
	if (unlikely(! hashtable_created(&self->ht)))
		hashtable_create(&self->ht, 256);
	hashtable_reserve(&self->ht);

	// use uuid as a hash
	pages->link.hash = pages->uuid->a ^ pages->uuid->b;
	hashtable_set(&self->ht, &pages->link);
}

static inline bool
track_cmp(Hashnode* node, void* ptr)
{
	// compare by id
	auto pages = container_of(node, Pages, link);
	return uuid_is(pages->uuid, ptr);
}

static inline Pages*
track_find(Track* self, Uuid* id, bool error_if_not_exists)
{
	// hash by uuid
	uint32_t hash = id->a ^ id->b;

	// match
	auto node = hashtable_get(&self->ht, hash, track_cmp, id);
	if (node)
		return container_of(node, Pages, link);

	if (error_if_not_exists)
	{
		char uuid[UUID_SZ];
		uuid_get(id, uuid, sizeof(uuid));
		error("storage object matching uuid '{s}' not found", uuid);
	}
	return NULL;
}
