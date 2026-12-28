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

typedef struct Request Request;

typedef enum
{
	REQUEST_COMMON,
	REQUEST_REPLAY,
	REQUEST_ACTION
} RequestType;

struct Request
{
	Db*         db;
	Endpoint    endpoint;
	RequestType type;
	Local       local;
	Output      output;
	Lock        lock;
	Lock        lock_db;
	Lock        lock_system;
};

always_inline static inline bool
request_is_replay(Request* self)
{
	return self->type == REQUEST_REPLAY;
}

always_inline static inline bool
request_is_action(Request* self)
{
	return self->type == REQUEST_ACTION;
}

static inline void
request_lock(Request* self)
{
	assert(! lock_active(&self->lock));

	// shared storage lock
	lock(&self->lock, &runtime()->storage, LOCK_SHARED);
}

static inline void
request_unlock(Request* self)
{
	unlock(&self->lock_system);
	unlock(&self->lock_db);
	unlock(&self->lock);
}

static inline void
request_reset(Request* self, bool unlock_storage)
{
	unlock(&self->lock_system);
	unlock(&self->lock_db);
	if (unlock_storage)
		unlock(&self->lock);

	self->type = REQUEST_COMMON;
	self->db   = NULL;
	endpoint_reset(&self->endpoint);
	output_reset(&self->output);
	local_reset(&self->local);

	coroutine_set_name(am_self(), "");
}

static inline void
request_free(Request* self)
{
	request_reset(self, true);
	endpoint_free(&self->endpoint);
	output_free(&self->output);
}

static inline void
request_init(Request* self)
{
	self->db   = NULL;
	self->type = REQUEST_COMMON;
	lock_init(&self->lock);
	lock_init(&self->lock_db);
	lock_init(&self->lock_system);
	endpoint_init(&self->endpoint);
	local_init(&self->local);
	output_init(&self->output);
}

static inline void
request_prepare(Request* self)
{
	// timestamp
	auto endpoint = &self->endpoint;
	endpoint->time = time_us();

	// random seed
	endpoint->seed = random_generate(&am_task->random);

	// set timezone
	auto timezone = &endpoint->timezone;
	str_set_str(timezone, &runtime()->timezone->name);
}

hot static inline void
request_auth(Request* self, Auth* auth, Token* token)
{
	// take locks and auth

	// db:       shared
	// storage:  shared
	// system:   none
	request_lock(self);

	// authenticate token
	auto endpoint = &self->endpoint;
	auto db = auth_run(auth, endpoint, token);

	// take db shared lock
	lock(&self->lock_db, &db->ddl, LOCK_SHARED);
	self->db = db;

	// set coroutine name for logging
	coroutine_set_name(am_self(), "{str}", &db->config->name);

	// set action limit (nested loop max)
	endpoint->loop = limits_get(&self->db->config->limits, LIMIT_LOOP);
}

hot static inline void
request_set_local(Request* self, bool with_limits)
{
	// set limits
	auto local = &self->local;
	if (with_limits)
		local->limits = &self->db->config->limits;

	// set timezone
	local->timezone = self->output.timezone;
	str_set_str(&local->db, &self->db->config->name);

	// set time
	local->time_us = self->endpoint.time;
	local->time_ms = local->time_us / 1000;

	// set random seed
	auto random = &local->random;
	random->seed[0] = self->endpoint.seed;
	random->seed[1] = random->seed[0] ^ local->time_us;
}

hot static inline void
request_set(Request* self, Db* db, bool with_limits)
{
	// take db shared lock
	lock(&self->lock_db, &db->ddl, LOCK_SHARED);

	// set db
	self->db = db;
	str_set_str(&self->endpoint.db, &self->db->config->name);

	// set coroutine name for logging
	coroutine_set_name(am_self(), "{str}", &db->config->name);

	// configure local
	request_set_local(self, with_limits);

	// set output local (enforce send limit)
	output_set_local(&self->output, &self->local);
}

static inline void
request_bind(Request* self, Str* name)
{
	// take storage lock
	request_lock(self);

	auto db = catalog_find_db(&share()->storage->catalog, name, true);
	request_set(self, db, false);
}

static inline void
request_upgrade(Request* self, Access* access)
{
	// upgrade locks

	// checkpoint, backup, repl, system
	if (access->utility_system)
	{
		// db:       none
		// storage:  shared
		// system:   exclusive
		request_unlock(self);

		lock(&self->lock_system, &runtime()->system, LOCK_EXCLUSIVE);
		lock(&self->lock, &runtime()->storage, LOCK_SHARED);

		// update database
		self->db = catalog_find_db(&share()->storage->catalog, &self->endpoint.db, true);
		return;
	}

	// db
	if (access->utility_db)
	{
		// db:       none
		// storage:  exclusive
		// system:   exclusive
		request_unlock(self);

		lock(&self->lock_system, &runtime()->system, LOCK_EXCLUSIVE);
		lock(&self->lock, &runtime()->storage, LOCK_EXCLUSIVE);

		// update database
		self->db = catalog_find_db(&share()->storage->catalog, &self->endpoint.db, true);
		return;
	}

	// ddl (regular path)

	// db:       exclusive
	// storage:  shared (keeping)
	// system:   none
	relock(&self->lock_db, LOCK_EXCLUSIVE);
}
