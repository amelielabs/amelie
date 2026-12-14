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

static inline void
check_permission_self(Grants* self, uint32_t perm)
{
	if (! grants_check_first(self, perm))
		error("{s}: permission denied", permission_name_of(perm));
}

static inline void
check_permission(Tr* self, uint32_t perm)
{
	if (self->grants)
		check_permission_self(self->grants, perm);
}

static inline void
check_parent(Tr* self, Db* on)
{
	auto db = db_of(self->db);

	// access from system db
	if (db->system)
		return;

	// access from parent (owner)
	if (uuid_is(db->rel.id, &on->config->id_parent))
		return;

	error("{str}: permission denied", on->rel.name);
}

hot static inline void
check_on(Tr* self, Db* on, bool allow_group, uint32_t perms)
{
	auto db = db_of(self->db);

	// access from self
	if (db == on)
		return;

	// access from system db
	if (db->system)
		return;

	// access from parent (owner)
	if (uuid_is(db->rel.id, &on->config->id_parent))
		return;

	// access from same parent group
	if (allow_group)
	{
		if (uuid_is(&db->config->id_parent, &on->config->id_parent))
			return;
	}

	// check permissions
	if (likely(grants_check(&db->config->grants, &on->config->name, perms)))
		return;

	error("{str}: permission denied", on->rel.name);
}
