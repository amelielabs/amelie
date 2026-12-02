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

typedef struct CatalogIf CatalogIf;
typedef struct Catalog   Catalog;
typedef struct Table     Table;
typedef struct Udf       Udf;
typedef struct Db        Db;
typedef struct Tag       Tag;

struct CatalogIf
{
	void (*udf_compile)(Catalog*, Udf*);
	void (*udf_free)(Udf*);
	bool (*udf_depends)(Udf*, Str*);
	void (*open)(Catalog*);
	void (*attach)(Catalog*, Db*);
	void (*detach)(Catalog*, Db*);
};

struct Catalog
{
	Rels       rels;
	Usage*     memory;
	Db*        gc;
	Rel*       parent;
	CatalogIf* iface;
	void*      iface_arg;
};

static inline void
catalog_init(Catalog*   self,
             CatalogIf* iface,
             void*      iface_arg,
             Usage*     memory,
             Rel*       parent)
{
	self->iface     = iface;
	self->iface_arg = iface_arg;
	self->memory    = memory;
	self->gc        = NULL;
	self->parent    = parent;
	rels_init(&self->rels);
}

static inline void
catalog_free(Catalog* self)
{
	rels_free(&self->rels);
}

static inline void
catalog_limit(Catalog* self, Tr* tr, RelType type, int limit_id)
{
	if (!tr->local || !tr->local->limits)
		return;

	auto limits = tr->local->limits;
	if (! limits_is_set(limits, limit_id))
		return;

	auto count = rels_count(&self->rels, type);
	if (unlikely(! limits_check(limits, limit_id, count + 1)))
		error("{s}s: limit reached", rel_type_of(type));
}

static inline Rel*
catalog_find(Catalog* self, RelType type, Str* name, bool error_if_not_exists)
{
	return rels_find(&self->rels, type, name, error_if_not_exists);
}

static inline Rel*
catalog_find_by(Catalog* self, RelType type, Uuid* id, bool error_if_not_exists)
{
	return rels_find_by(&self->rels, type, id, error_if_not_exists);
}

static inline Table*
catalog_find_table(Catalog* self, Str* name, bool error_if_not_exists)
{
	return (Table*)rels_find(&self->rels, REL_TABLE, name, error_if_not_exists);
}

static inline Udf*
catalog_find_udf(Catalog* self, Str* name, bool error_if_not_exists)
{
	return (Udf*)rels_find(&self->rels, REL_UDF, name, error_if_not_exists);
}

static inline Db*
catalog_find_db(Catalog* self, Str* name, bool error_if_not_exists)
{
	return (Db*)rels_find(&self->rels, REL_DB, name, error_if_not_exists);
}

static inline Db*
catalog_find_db_by(Catalog* self, Uuid* id, bool error_if_not_exists)
{
	return (Db*)rels_find_by(&self->rels, REL_DB, id, error_if_not_exists);
}

static inline Tag*
catalog_find_tag(Catalog* self, Str* name, bool error_if_not_exists)
{
	return (Tag*)rels_find(&self->rels, REL_TAG, name, error_if_not_exists);
}
