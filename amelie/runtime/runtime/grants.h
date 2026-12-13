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

typedef struct Grant  Grant;
typedef struct Grants Grants;

struct Grant
{
	Uuid     id;
	uint32_t permissions;
};

struct Grants
{
	Grant* current;
	bool   admin;
	Buf    list;
};

static inline void
grants_init(Grants* self)
{
	self->current = NULL;
	self->admin   = false;
	buf_init(&self->list);
}

static inline void
grants_free(Grants* self)
{
	buf_free(&self->list);
}

static inline void
grants_reset(Grants* self)
{
	self->current = NULL;
	self->admin   = false;
	buf_reset(&self->list);
}

static inline void
grants_set_admin(Grants* self, bool value)
{
	self->admin = value;
}

static inline bool
grants_empty(Grants* self)
{
	return buf_empty(&self->list);
}

hot static inline Grant*
grants_find(Grants* self, Uuid* id)
{
	auto pos = (Grant*)self->list.start;
	auto end = (Grant*)self->list.position;
	for (; pos < end; pos++)
		if (uuid_is(&pos->id, id))
			return pos;
	return NULL;
}

hot static inline Grant*
grants_add(Grants* self, Uuid* id, uint32_t permissions)
{
	// update existing name grants
	auto grant = grants_find(self, id);
	if (grant)
	{
		grant->permissions |= permissions;
		return grant;
	}

	// new grant
	grant = (Grant*)buf_emplace(&self->list, sizeof(Grant));
	grant->id          = *id;
	grant->permissions = permissions;
	return grant;
}

hot static inline void
grants_copy(Grants* self, Grants* from)
{
	auto pos = (Grant*)from->list.start;
	auto end = (Grant*)from->list.position;
	for (; pos < end; pos++)
		grants_add(self, &pos->id, pos->permissions);
}

hot static inline bool
grants_check_current(Grants* self, uint32_t permissions)
{
	if (self->admin || !self->current)
		return true;
	return (self->current->permissions & permissions) == permissions;
}

hot static inline bool
grants_check(Grants* self, Uuid* id, uint32_t permissions)
{
	if (self->admin)
		return true;
	auto grant = grants_find(self, id);
	if (! grant)
		return false;
	return (grant->permissions & permissions) == permissions;
}

static inline void
grants_read(Grants* self, uint8_t** pos)
{
	// [[id, permission, ...], ...]
	unpack_array(pos);
	while (! unpack_array_end(pos))
	{
		unpack_array(pos);

		// uuid
		Str str;
		unpack_str(pos, &str);
		Uuid id;
		uuid_set(&id, &str);

		// permission, ...
		uint32_t permissions = PERM_NONE;
		while (! unpack_array_end(pos))
		{
			Str name;
			unpack_str(pos, &name);
			uint32_t permission;
			if (permission_of(&name, &permission) == -1)
				error("grants: unrecognized permission '{str}'", &name);
			permissions |= permission;
		}
		grants_add(self, &id, permissions);
	}
}

static inline void
grants_write(Grants* self, Buf* buf, int flags)
{
	// [[id, permission, ...], ...]
	unused(flags);
	encode_array(buf);
	auto pos = (Grant*)self->list.start;
	auto end = (Grant*)self->list.position;
	for (; pos < end; pos++)
	{
		encode_array(buf);
		encode_uuid(buf, &pos->id);
		uint32_t permissions = pos->permissions;
		while (permissions > 0)
		{
			auto id = permission_next(&permissions);
			auto name = permission_name_of(id);
			encode_cstr(buf, name);
		}
		encode_array_end(buf);
	}
	encode_array_end(buf);
}
