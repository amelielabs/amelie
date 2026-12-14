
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
#include <amelie_index.h>
#include <amelie_part.h>
#include <amelie_catalog.h>

static void
grant_if_commit(Log* self, LogOp* op)
{
	unused(self);
	unused(op);
}

static void
grant_if_abort(Log* self, LogOp* op)
{
	// restore grants
	uint8_t* pos = log_data_of(self, op);
	auto db = db_of(op->rel);
	auto grants = &db->config->grants;
	grants_reset(grants);
	grants_read(grants, &pos);
}

static LogIf grant_if =
{
	.commit = grant_if_commit,
	.abort  = grant_if_abort
};

void
db_grant_of(Catalog* self,
            Tr*      tr,
            Db*      db,
            Str*     to,
            bool     grant,
            uint32_t perms)
{
	// (no check)
	unused(self);

	// update table
	log_ddl(&tr->log, &grant_if, NULL, &db->rel);

	// save previous grants
	auto grants = &db->config->grants;
	grants_write(grants, &tr->log.data, 0);

	// set new grants
	if (grant)
		grants_add(grants, to, perms);
	else
		grants_remove(grants, to, perms);
}

void
db_grant_rename_of(Catalog* self,
                   Tr*      tr,
                   Db*      db,
                   Str*     name,
                   Str*     name_new)
{
	// (no check)
	unused(self);

	// update table
	log_ddl(&tr->log, &grant_if, NULL, &db->rel);

	// save previous grants
	auto grants = &db->config->grants;
	grants_write(grants, &tr->log.data, 0);

	// rename and replace grants
	Grants grants_new;
	grants_init(&grants_new);
	defer(grants_free, &grants_new);
	grants_copy_rename(&grants_new, grants, name, name_new);
	grants_reset(grants);
	grants_copy(grants, &grants_new);
}

bool
db_grant(Catalog* self,
         Tr*      tr,
         Str*     on,
         Str*     to,
         bool     grant,
         uint32_t perms,
         bool     if_exists)
{
	auto db = catalog_find_db(self, to, false);
	if (! db)
	{
		if (! if_exists)
			error("db '{str}': not exists", to);
		return false;
	}

	if (str_empty(on))
	{
		// GRANT  perm TO b
		// REVOKE perm FROM b
		check_parent(tr, db);

		// PERM_SYSTEM for system wide grants
		if (((perms & PERM_SYSTEM) > 0) ||
		    ((perms & PERM_DATABASE) > 0))
			check_permission(tr, PERM_SYSTEM);

		// system is immutable
		if (db->system)
			error("db '{str}': system db is immutable", to);

	} else
	{
		// GRANT  perm ON a TO b
		// REVOKE perm ON a FROM b
		auto db_on = catalog_find_db(self, on, true);
		check_parent(tr, db_on);

		if (db_on->system)
			check_permission(tr, PERM_SYSTEM);

		// validate grants
		if (((perms & PERM_SYSTEM) > 0) ||
		    ((perms & PERM_DATABASE) > 0))
			error("db '{str}': invalid operation", to);

		to = on;
	}

	// grant/revoke
	db_grant_of(self, tr, db, to, grant, perms);
	return true;
}

void
db_grant_validate(Catalog* self, Tr* tr, Str* name, Grants* grants)
{
	// validate permissions
	auto grant = grants_first(grants);
	while (grant)
	{
		Str to;
		str_set(&to, (char*)grant->name, grant->name_size);

		auto perms = grant->permissions;
		if (str_compare(&to, name))
		{
			// PERM_SYSTEM for system wide grants
			if (((perms & PERM_SYSTEM) > 0) ||
			    ((perms & PERM_DATABASE) > 0))
				check_permission(tr, PERM_SYSTEM);

		} else
		{
			// validate grants
			if (((perms & PERM_SYSTEM) > 0) ||
			    ((perms & PERM_DATABASE) > 0))
				error("db '{str}': invalid permissions", name);

			// ensure db exists
			catalog_find_db(self, &to, true);
		}

		grant = grants_next(grants, grant);
	}
}
