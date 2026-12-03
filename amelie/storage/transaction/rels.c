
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
#include <amelie_heap>
#include <amelie_transaction.h>

void
rels_init(Rels* self)
{
	hashtable_init(&self->ht);
	hashtable_init(&self->htid);
	self->list_count = 0;
	list_init(&self->list);
}

void
rels_free(Rels* self)
{
	list_foreach_reverse_safe(&self->list)
	{
		auto rel = list_at(Rel, link);

		hashtable_delete(&self->ht, &rel->link_ht);
		if (rel->id != NULL)
			hashtable_delete(&self->htid, &rel->link_htid);

		rel_free(rel);
	}
	self->list_count = 0;
	list_init(&self->list);

	hashtable_free(&self->ht);
	hashtable_free(&self->htid);
}

static inline void
rels_set_ht(Rels* self, Rel* rel)
{
	// add relation to the hash table
	if (unlikely(! hashtable_created(&self->ht)))
		hashtable_create(&self->ht, 256);
	hashtable_reserve(&self->ht);

	// hash by name
	uint32_t hash = 0;
	hash = hash_murmur3_32(str_u8(rel->name), str_size(rel->name), hash);
	rel->link_ht.hash = hash;
	hashtable_set(&self->ht, &rel->link_ht);
}

static inline void
rels_set_htid(Rels* self, Rel* rel)
{
	// add relation to the hash table by id
	if (unlikely(! hashtable_created(&self->htid)))
		hashtable_create(&self->htid, 256);
	hashtable_reserve(&self->htid);

	// use uuid as a hash
	uint32_t hash = rel->id->a ^ rel->id->b;
	rel->link_htid.hash = hash;
	hashtable_set(&self->htid, &rel->link_htid);
}

static inline void
rels_set(Rels* self, Rel* rel)
{
	// previous version should not exists
	list_append(&self->list, &rel->link);
	self->list_count++;

	// add relation to the hash tables by name and id
	rels_set_ht(self, rel);
	if (rel->id)
		rels_set_htid(self, rel);
}

static inline void
rels_delete(Rels* self, Rel* rel)
{
	list_unlink(&rel->link);
	list_init(&rel->link);
	self->list_count--;
	hashtable_delete(&self->ht, &rel->link_ht);
	if (rel->id != NULL)
		hashtable_delete(&self->htid, &rel->link_htid);
}

void
rels_replace(Rels* self, Rel* prev, Rel* rel)
{
	rels_delete(self, prev);
	rels_set(self, rel);
}

static void
create_if_commit(Log* self, LogOp* op)
{
	unused(self);
	unused(op);
}

static void
create_if_abort(Log* self, LogOp* op)
{
	unused(self);
	Rels* rels = op->iface_arg;
	rels_delete(rels, op->rel);
	rel_drop(op->rel);
}

static LogIf create_if =
{
	.commit = create_if_commit,
	.abort  = create_if_abort
};

void
rels_create(Rels* self, Tr* tr, Rel* rel)
{
	// update rels
	rels_set(self, rel);

	// update transaction log
	log_ddl(&tr->log, &create_if, self, rel);
}

static void
drop_if_commit(Log* self, LogOp* op)
{
	unused(self);
	rel_drop(op->rel);
}

static void
drop_if_abort(Log* self, LogOp* op)
{
	unused(self);
	Rels* rels = op->iface_arg;
	rels_set(rels, op->rel);
}

static LogIf drop_if =
{
	.commit = drop_if_commit,
	.abort  = drop_if_abort
};

void
rels_drop(Rels* self, Tr* tr, Rel* rel)
{
	// update rels
	rels_delete(self, rel);

	// update transaction log
	log_ddl(&tr->log, &drop_if, self, rel);
}

void
rels_rename(Rels* self, Rel* rel, Str* name)
{
	rels_delete(self, rel);

	if (! str_compare(rel->name, name))
		str_assign(rel->name, name);

	// update hash tables with new name
	//
	// (new name must be unique)
	//
	rels_set(self, rel);
}

void
rels_list(Rels* self, RelType type, Buf* buf, Str* name, int flags)
{
	if (name)
	{
		// show <type>
		auto rel = rels_find(self, type, name, false);
		if (rel)
		{
			rel_show(rel, buf, flags);
			return;
		}
		encode_null(buf);
		return;
	}

	// show <types>
	encode_array(buf);
	list_foreach(&self->list)
	{
		auto rel = list_at(Rel, link);
		if (type != REL_UNDEF && rel->type != type)
			continue;
		rel_show(rel, buf, flags);
	}
	encode_array_end(buf);
}

void
rels_list_rel(Rels* self, Buf* buf, Str* name, int flags)
{
	if (name)
	{
		// show rel
		auto rel = rels_find(self, REL_UNDEF, name, false);
		if (rel)
		{
			if (flags_has(flags, FCREATE))
				rel_show(rel, buf, flags);
			else
				rel_write(rel, buf, flags);
			return;
		}
		encode_null(buf);
		return;
	}

	// show rels
	encode_array(buf);
	list_foreach(&self->list)
	{
		auto rel = list_at(Rel, link);
		if (flags_has(flags, FCREATE))
			rel_show(rel, buf, flags);
		else
			rel_write(rel, buf, flags);
	}
	encode_array_end(buf);
}

hot static inline bool
rels_cmp(Hashnode* node, void* ptr)
{
	// compare by name
	Str* name = ptr;
	auto rel = container_of(node, Rel, link_ht);
	return str_compare(rel->name, name);
}

Rel*
rels_find(Rels* self, RelType type, Str* name, bool error_if_not_exists)
{
	// hash name
	uint32_t hash = 0;
	hash = hash_murmur3_32(str_u8(name), str_size(name), hash);

	// match relation
	auto node = hashtable_get(&self->ht, hash, rels_cmp, name);
	if (node)
	{
		auto rel = container_of(node, Rel, link_ht);
		if (type == REL_UNDEF || type == rel->type)
			return rel;
	}

	if (error_if_not_exists)
		error("{s} '{str}': not exists", rel_type_of(type), name);
	return NULL;
}

hot static inline bool
rels_cmp_by(Hashnode* node, void* ptr)
{
	// compare by id
	Uuid* arg = ptr;
	auto rel = container_of(node, Rel, link_htid);
	if (! rel->id)
		return false;
	return uuid_is(rel->id, arg);
}

Rel*
rels_find_by(Rels* self, RelType type, Uuid* id, bool error_if_not_exists)
{
	// hash by uuid
	uint32_t hash = id->a ^ id->b;

	// match relation
	auto node = hashtable_get(&self->htid, hash, rels_cmp_by, id);
	if (node)
	{
		auto rel = container_of(node, Rel, link_htid);
		if (type == REL_UNDEF || type == rel->type)
			return rel;
	}

	if (error_if_not_exists)
	{
		char uuid[UUID_SZ];
		uuid_get(id, uuid, sizeof(uuid));
		error("{s} with uuid '{s}' not found", rel_type_of(type), uuid);
	}
	return NULL;
}

hot int
rels_count(Rels* self, RelType type)
{
	int count = 0;
	list_foreach(&self->list)
	{
		auto rel = list_at(Rel, link);
		if (rel->type != type)
			continue;
		count++;
	}
	return count;
}
