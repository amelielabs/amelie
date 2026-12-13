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

typedef struct Db Db;

struct Db
{
	Rel       rel;
	Catalog   catalog;
	Catalog*  databases;
	Usage     memory;
	PageMgr   page_mgr;
	Archive   archive;

	uint64_t  inv_revoked;
	uint32_t  inv_seq;

	int       commit;
	bool      system;
	bool      dirty;
	Resource  ddl;

	Task*     compute;
	DbConfig* config;
	Db*       next;
};

bool db_create(Catalog*, Tr*, DbConfig*, bool);
bool db_drop(Catalog*, Tr*, Str*, bool, bool);
bool db_rename(Catalog*, Tr*, Str*, Str*, bool);
bool db_revoke_token(Catalog*, Tr*, Str*, Str*, bool);
bool db_describe(Catalog*, Tr*, Str*, Str*, bool);
bool db_limit_set(Catalog*, Tr*, Str*, Limits*, bool);
bool db_limit_unset(Catalog*, Tr*, Str*, uint64_t, bool);
bool db_grant(Catalog*, Tr*, Str*, Str*, bool, uint32_t, bool);

always_inline static inline Db*
db_of(Rel* self)
{
	return (Db*)self;
}

static inline void
db_dirty(Db* self, bool value)
{
	self->dirty = value;
}

static inline void
db_invalidate(Db* self)
{
	self->inv_seq++;
}

static inline void
db_cleanup(Db* self)
{
	if (self->config)
		db_config_free(self->config);
	am_free(self);
}

static inline void
db_check_ownership(Tr* self, Db* on)
{
	// only parent or system db (amelie)
	auto db = db_of(self->db);
	if (uuid_is(db->rel.id, &on->config->id_parent))
		return;

	if (! db->system)
		error("{str}: permission denied", on->rel.name);
}

hot static inline void
db_check_to(Tr* self, Db* to, uint32_t perms)
{
	auto db = db_of(self->db);

	// access from system db
	if (db->system)
		return;

	// owner
	if (uuid_is(db->rel.id, &to->config->id_parent))
		return;

	// check permissions
	if (! self->grants)
		return;

	if (likely(grants_check(self->grants, &to->config->name, perms)))
		return;

	error("{str}: permission denied", to->rel.name);
}
