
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
db_sync_limits(Db* self)
{
	// memory
	auto limits = &self->config->limits;
	if (limits_is_set(limits, LIMIT_MEMORY))
		usage_set_limit(&self->memory, true, limits_get(limits, LIMIT_MEMORY));
	else
		usage_set_limit(&self->memory, false, 0);
}

static inline void
db_sync_revoke(Db* self)
{
	if (str_empty(&self->config->revoked_at))
	{
		self->inv_revoked = 0;
		return;
	}
	Timestamp ts;
	timestamp_init(&ts);
	timestamp_set(&ts, &self->config->revoked_at);
	auto time = timestamp_get_unixtime(&ts, runtime()->timezone);
	self->inv_revoked = time / 1000 / 1000;
}

static inline void
db_free(Db* self, bool drop)
{
	unused(drop);

	// undeploy
	self->databases->iface->detach(self->databases, self);

	// free relations
	catalog_free(&self->catalog);

	// free pages
	auto gc = self->archive.checkpoint != NULL;
	page_mgr_free(&self->page_mgr);
	archive_free(&self->archive);

	// schedule delayed storage removal,
	// if the database has checkpoints
	if (drop && gc)
	{
		self->next = self->databases->gc;
		self->databases->gc = self;
		return;
	}

	if (self->config)
		db_config_free(self->config);

	am_free(self);
}

static inline void
db_show(Db* self, Buf* buf, int flags)
{
	if (flags_has(flags, FCREATE))
		describe(&self->rel, buf, flags);
	else
		db_config_write(self->config, buf, flags);
}

static inline Db*
db_allocate(Catalog* databases, DbConfig* config)
{
	Db* self = am_malloc(sizeof(Db));
	self->config      = db_config_copy(config);
	self->inv_revoked = 0;
	self->inv_seq     = 0;
	self->commit      = 0;
	self->system      = str_is(&config->name, "amelie", 6);
	self->dirty       = true;
	self->compute     = NULL;
	self->databases   = databases;
	self->next        = NULL;
	archive_init(&self->archive, &self->config->id);
	resource_init(&self->ddl);

	// prepare arena
	page_mgr_init(&self->page_mgr);
	usage_init(&self->memory, "memory");

	db_sync_limits(self);

	// prepare catalog
	catalog_init(&self->catalog,
	             databases->iface,
	             databases->iface_arg,
	             &self->memory,
	             &self->rel);

	// set relation
	auto rel = &self->rel;
	rel_init(rel, REL_DB);
	rel_set_id(rel, &self->config->id);
	rel_set_name(rel, &self->config->name);
	rel_set_description(rel, &self->config->description);
	rel_set_show(rel, (RelShow)db_show);
	rel_set_free(rel, (RelFree)db_free);
	return self;
}

static void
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

bool
db_create(Catalog*  self,
          Tr*       tr,
          DbConfig* config,
          bool      if_not_exists)
{
	// PERM_DATABASE
	check_permission(tr, PERM_DATABASE);

	// make sure db does not exists
	auto rel = catalog_find(self, REL_UNDEF, &config->name, false);
	if (rel)
	{
		if (! if_not_exists)
			error("relation '{str}': already exists", &config->name);
		return false;
	}

	// make sure db id is unique
	auto rel_id = catalog_find_by(self, REL_UNDEF, &config->id, false);
	if (rel_id)
		error("relation '{str}': conflict by uuid with existing relation",
		       rel_id->name);

	// ensure sure parent exists
	if (! str_is(&config->name, "amelie", 6))
		catalog_find_by(self, REL_UNDEF, &config->id_parent, true);

	// validate grants
	if (! state_recover())
		db_grant_validate(self, tr, &config->name, &config->grants);

	// create db
	auto db = db_allocate(self, config);
	rels_create(&self->rels, tr, &db->rel);

	// update timestamps
	db_sync_revoke(db);

	// deploy db
	self->iface->attach(self, db);
	return true;
}

static void
db_drop_cascade(Catalog* self,
                Tr*      tr,
                Db*      db,
                bool     cascade)
{
	if (cascade)
	{
		// recursive drop
		for (;;)
		{
			Db* drop = NULL;
			list_foreach(&self->rels.list)
			{
				auto rel = list_at(Rel, link);
				auto ref = db_of(rel);
				if (uuid_is(&ref->config->id_parent, &db->config->id))
				{
					drop = ref;
					break;
				}
			}
			if (! drop)
				break;
			db_drop_cascade(self, tr, drop, true);
		}

	} else
	{
		// ensure no deps
		list_foreach(&self->rels.list)
		{
			auto rel = list_at(Rel, link);
			auto ref = db_of(rel);
			if (uuid_is(&ref->config->id_parent, &db->config->id))
				error("db '{str}': has children", &db->config->name);
		}
	}

	// invalidate tokens
	db_invalidate(db);

	// drop db by object
	rels_drop(&self->rels, tr, &db->rel);
}

bool
db_drop(Catalog* self,
        Tr*      tr,
        Str*     name,
        bool     if_exists,
        bool     cascade)
{
	auto db = catalog_find_db(self, name, false);
	if (! db)
	{
		if (! if_exists)
			error("db '{str}': not exists", name);
		return false;
	}

	// only owner or system
	check_parent(tr, db);

	// system is immutable
	if (db->system)
		error("db '{str}': system db cannot be dropped", name);

	db_drop_cascade(self, tr, db, cascade);
	return true;
}

static void
rename_if_commit(Log* self, LogOp* op)
{
	unused(self);
	unused(op);
}

static void
rename_if_abort(Log* self, LogOp* op)
{
	// set previous name
	uint8_t* pos = log_data_of(self, op);
	Str name;
	unpack_str(&pos, &name);

	Catalog* catalog = op->iface_arg;
	rels_rename(&catalog->rels, op->rel, &name);
}

static LogIf rename_if =
{
	.commit = rename_if_commit,
	.abort  = rename_if_abort
};

bool
db_rename(Catalog* self,
          Tr*      tr,
          Str*     name,
          Str*     name_new,
          bool     if_exists)
{
	auto db = catalog_find_db(self, name, false);
	if (! db)
	{
		if (! if_exists)
			error("db '{str}': not exists", name);
		return false;
	}

	// only owner or system
	check_parent(tr, db);

	// system is immutable
	if (db->system)
		error("db '{str}': system db cannot be renamed", name);

	// ensure new db does not exists
	if (catalog_find_db(self, name_new, false))
		error("db '{str}': already exists", name_new);

	// invalidate tokens
	db_invalidate(db);

	// update db
	log_ddl(&tr->log, &rename_if, self, &db->rel);

	// save name for rollback
	encode_str(&tr->log.data, name);

	// set new name
	rels_rename(&self->rels, &db->rel, name_new);
	return true;
}

static void
revoke_token_if_commit(Log* self, LogOp* op)
{
	unused(self);
	unused(op);
}

static void
revoke_token_if_abort(Log* self, LogOp* op)
{
	// set previous revoked_at
	uint8_t* pos = log_data_of(self, op);
	Str value;
	unpack_str(&pos, &value);

	auto db = db_of(op->rel);
	db_config_set_revoked_at(db->config, &value);
	db_sync_revoke(db);
}

static LogIf revoke_token_if =
{
	.commit = revoke_token_if_commit,
	.abort  = revoke_token_if_abort
};

bool
db_revoke_token(Catalog* self,
                Tr*      tr,
                Str*     name,
                Str*     revoked_at,
                bool     if_exists)
{
	auto db = catalog_find_db(self, name, false);
	if (! db)
	{
		if (! if_exists)
			error("db '{str}': not exists", name);
		return false;
	}

	// only owner or system
	check_parent(tr, db);

	// system is immutable
	if (db->system)
		error("db '{str}': system db is immutable", name);

	// invalidate tokens
	db_invalidate(db);

	// update db
	log_ddl(&tr->log, &revoke_token_if, NULL, &db->rel);

	// save previous revoked_at for rollback
	encode_str(&tr->log.data, &db->config->revoked_at);

	// set revoked_at
	db_config_set_revoked_at(db->config, revoked_at);

	// update timestamps
	db_sync_revoke(db);
	return true;
}

static void
describe_if_commit(Log* self, LogOp* op)
{
	unused(self);
	unused(op);
}

static void
describe_if_abort(Log* self, LogOp* op)
{
	// set previous description
	uint8_t* pos = log_data_of(self, op);
	Str value;
	unpack_str(&pos, &value);

	auto db = db_of(op->rel);
	db_config_set_description(db->config, &value);
}

static LogIf describe_if =
{
	.commit = describe_if_commit,
	.abort  = describe_if_abort
};

bool
db_describe(Catalog* self,
            Tr*      tr,
            Str*     name,
            Str*     description,
            bool     if_exists)
{
	auto db = catalog_find_db(self, name, false);
	if (! db)
	{
		if (! if_exists)
			error("db '{str}': not exists", name);
		return false;
	}

	// only owner or system
	check_parent(tr, db);

	// system is immutable
	if (db->system)
		error("db '{str}': system db is immutable", name);

	// update db
	log_ddl(&tr->log, &describe_if, NULL, &db->rel);

	// save previous description
	encode_str(&tr->log.data, &db->config->description);

	// set new description
	db_config_set_description(db->config, description);
	return true;
}

static void
limit_set_if_commit(Log* self, LogOp* op)
{
	unused(self);
	unused(op);
}

static void
limit_set_if_abort(Log* self, LogOp* op)
{
	// set previous limits
	uint8_t* pos = log_data_of(self, op);
	Limits limits;
	limits_init(&limits);
	limits_read(&limits, &pos);

	auto db = db_of(op->rel);
	limits_copy(&db->config->limits, &limits);

	db_sync_limits(db);
}

static LogIf limit_set_if =
{
	.commit = limit_set_if_commit,
	.abort  = limit_set_if_abort
};

bool
db_limit_set(Catalog* self,
             Tr*      tr,
             Str*     name,
             Limits*  limits,
             bool     if_exists)
{
	auto db = catalog_find_db(self, name, false);
	if (! db)
	{
		if (! if_exists)
			error("db '{str}': not exists", name);
		return false;
	}

	// only owner or system
	check_parent(tr, db);

	// update db
	log_ddl(&tr->log, &limit_set_if, NULL, &db->rel);

	// save previous limits
	limits_write(&db->config->limits, &tr->log.data);

	// set new limits
	limits_copy(&db->config->limits, limits);

	db_sync_limits(db);
	return true;
}

bool
db_limit_unset(Catalog* self,
               Tr*      tr,
               Str*     name,
               uint64_t mask,
               bool     if_exists)
{
	auto db = catalog_find_db(self, name, false);
	if (! db)
	{
		if (! if_exists)
			error("db '{str}': not exists", name);
		return false;
	}

	// only owner or system
	check_parent(tr, db);

	// update db
	log_ddl(&tr->log, &limit_set_if, NULL, &db->rel);

	// save previous limits
	limits_write(&db->config->limits, &tr->log.data);

	// update limits
	db->config->limits.flags &= ~mask;

	db_sync_limits(db);
	return true;
}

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

	// update db
	log_ddl(&tr->log, &grant_if, NULL, &db->rel);

	// save previous grants
	auto grants = &db->config->grants;
	grants_write(grants, &tr->log.data, 0);

	// set new grants
	if (grant)
		grants_add(grants, to, perms);
	else
		grants_remove(grants, to, perms);
	return true;
}
