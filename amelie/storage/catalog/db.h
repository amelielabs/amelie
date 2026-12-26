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
	PageMgr   page_mgr;

	uint64_t  checkpoint;
	uint64_t  inv_revoked;
	uint32_t  inv_seq;

	int       commit;
	bool      system;
	bool      dirty;
	Resource  ddl;

	Task*     compute;
	DbConfig* config;
};

bool db_create(Catalog*, Tr*, DbConfig*, bool);
bool db_drop(Catalog*, Tr*, Str*, bool, bool);
bool db_rename(Catalog*, Tr*, Str*, Str*, bool);
bool db_revoke_token(Catalog*, Tr*, Str*, Str*, bool);
bool db_describe(Catalog*, Tr*, Str*, Str*, bool);
bool db_limit_set(Catalog*, Tr*, Str*, Limits*, bool);
bool db_limit_unset(Catalog*, Tr*, Str*, uint64_t, bool);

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
