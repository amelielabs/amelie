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

typedef struct Gtr Gtr;

struct Gtr
{
	Msg       msg;
	Tr        tr;
	Access*   access;
	Db*       db;
	Buf       execute;
	Buf       commit_write;
	Event     commit;
	Usage     usage;
	Endpoint* endpoint;
	Local*    local;
};

static inline void
gtr_init(Gtr* self)
{
	self->access   = NULL;
	self->db       = NULL;
	self->endpoint = NULL;
	self->local    = NULL;
	tr_init(&self->tr);
	buf_init(&self->execute);
	buf_init(&self->commit_write);
	event_init(&self->commit);
	usage_init(&self->usage, "write");
	msg_init(&self->msg, MSG_GTR);
}

static inline void
gtr_reset(Gtr* self)
{
	self->access   = NULL;
	self->db       = NULL;
	self->endpoint = NULL;
	self->local    = NULL;
	tr_reset(&self->tr);
	buf_reset(&self->execute);
	buf_reset(&self->commit_write);
	usage_reset(&self->usage);
}

static inline void
gtr_free(Gtr* self)
{
	gtr_reset(self);
	tr_free(&self->tr);
	buf_free(&self->execute);
	buf_free(&self->commit_write);
}

static inline void
gtr_begin(Gtr*      self, Local* local, Db* db,
          Access*   access,
          Endpoint* endpoint)
{
	self->local    = local;
	self->endpoint = endpoint;
	self->db       = db;

	// set write limit
	auto limits = local->limits;
	if (limits && limits_is_set(limits, LIMIT_WRITE))
		usage_set_limit(&self->usage, true, limits_get(limits, LIMIT_WRITE));

	// set db
	auto tr = &self->tr;
	tr_set_db(tr, &db->rel);
	tr_set_local(tr, local);
	tr_set_limit(tr, &self->usage);

	event_attach(&self->commit);

	// set access
	self->access = access;
}

static inline void
gtr_commit(Gtr* self)
{
	// include db in the next checkpoint
	if (! self->access->ro)
		db_dirty(self->db, true);

	// commit
	tr_commit(&self->tr);
}

static inline void
gtr_abort(Gtr* self)
{
	tr_abort(&self->tr);
}

static inline void
gtr_write(Gtr* self, Uuid* uuid, int flags)
{
	auto endpoint = self->endpoint;
	auto buf      = &self->commit_write;
	auto offset   =
		record_begin(buf, uuid,
		             &endpoint->timezone,
		              endpoint->time,
		              endpoint->seed,
		              flags);
	record_rel(buf, &endpoint->rel);
	record_content_type(buf, &endpoint->content_type);
	record_content(buf, &endpoint->content);
	record_end(buf, offset);
}
