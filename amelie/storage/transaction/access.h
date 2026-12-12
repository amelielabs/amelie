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

typedef struct AccessRel AccessRel;
typedef struct Access    Access;

enum
{
	ACCESS_NONE   = 0,
	ACCESS_INSERT = 1ul << 0,
	ACCESS_UPDATE = 1ul << 1,
	ACCESS_DELETE = 1ul << 2,
	ACCESS_SELECT = 1ul << 3,
	ACCESS_CALL   = 1ul << 4
};

struct AccessRel
{
	Rel*     rel;
	uint32_t access;
};

struct Access
{
	int  count;
	Buf  list;
	bool ro;
	bool publish;
	bool deploy;
	bool utility;
	bool utility_system;
	bool utility_db;
};

static inline AccessRel*
access_at(Access* self, int order)
{
	return &((AccessRel*)self->list.start)[order];
}

static inline void
access_init(Access* self)
{
	self->ro             = true;
	self->publish        = false;
	self->deploy         = false;
	self->utility        = false;
	self->utility_system = false;
	self->utility_db     = false;
	self->count          = 0;
	buf_init(&self->list);
}

static inline void
access_free(Access* self)
{
	buf_free(&self->list);
}

static inline void
access_reset(Access* self)
{
	self->ro             = true;
	self->publish        = false;
	self->deploy         = false;
	self->utility        = false;
	self->utility_system = false;
	self->utility_db     = false;
	self->count          = 0;
	buf_reset(&self->list);
}

static inline bool
access_empty(Access* self)
{
	return !self->count;
}

static inline bool
access_ro(Access* self)
{
	return self->ro;
}

static inline void
access_set_publish(Access* self)
{
	self->publish = true;
}

static inline void
access_set_deploy(Access* self)
{
	self->deploy = true;
}

static inline bool
access_is_dml(uint32_t access)
{
	return (access & ACCESS_INSERT) ||
	       (access & ACCESS_UPDATE) ||
	       (access & ACCESS_DELETE);
}

hot static inline void
access_add(Access* self, Rel* rel, uint32_t access)
{
	if (access_is_dml(access))
		self->ro = false;

	// add unique relation
	for (auto i = 0; i < self->count; i++)
	{
		auto ref = access_at(self, i);
		if (ref->rel == rel)
		{
			ref->access |= access;
			return;
		}
	}

	auto ref  = (AccessRel*)buf_emplace(&self->list, sizeof(AccessRel));
	ref->rel    = rel;
	ref->access = access;
	self->count++;
}

hot static inline void
access_merge(Access* self, Access* access)
{
	if (access->publish)
		self->publish = true;

	if (access->deploy)
		self->deploy = true;

	if (access->utility)
		self->utility = true;

	if (access->utility_system)
		self->utility_system = true;

	if (access->utility_db)
		self->utility_db = true;

	for (auto i = 0; i < access->count; i++)
	{
		auto rel = access_at(access, i);
		access_add(self, rel->rel, rel->access);
	}
}

hot static inline AccessRel*
access_find(Access* self, Str* name)
{
	for (auto i = 0; i < self->count; i++)
	{
		auto rel = access_at(self, i);
		if (str_compare(rel->rel->name, name))
			return rel;
	}
	return NULL;
}
