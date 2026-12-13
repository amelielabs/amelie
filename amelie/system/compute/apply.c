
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
#include <amelie_server>
#include <amelie_heap>
#include <amelie_storage>
#include <amelie_repl>
#include <amelie_vm>
#include <amelie_compute.h>

static void
apply_record(Apply* self, Db* db, Record* record, RequestType type)
{
	auto compute  = self->compute;
	auto req      = &self->req;
	auto endpoint = &req->endpoint;

	// reset request (unlock last db but keep storage lock)
	request_reset(req, false);

	// todo: output to none
	buf_reset(&self->buf);
	output_set_buf(&req->output, &self->buf);
	output_set(&req->output, endpoint, &output_json, NULL);

	// restore request
	record_read(record,
	            &endpoint->timezone,
	            &endpoint->time,
	            &endpoint->seed,
	            &endpoint->loop,
	            &endpoint->rel,
	            &endpoint->content_type,
	            &endpoint->content);

	// assign db
	request_set(req, db, false);
	req->type = type;

	// execute
	compute->iface->session_execute(self->session, req);
}

static void
apply_group(Apply* self, Db* parent, bool parent_include, Record* record)
{
	auto compute  = self->compute;
	auto req      = &self->req;
	auto endpoint = &req->endpoint;

	// todo: output to none
	output_set_buf(&req->output, &self->buf);
	output_set(&req->output, endpoint, &output_json, NULL);
	req->type = REQUEST_ACTION;

	// restore request
	record_read(record,
	            &endpoint->timezone,
	            &endpoint->time,
	            &endpoint->seed,
	            &endpoint->loop,
	            &endpoint->rel,
	            &endpoint->content_type,
	            &endpoint->content);

	// execute on children (with or without parent)
	auto catalog = &share()->storage->catalog;
	list_foreach(&catalog->rels.list)
	{
		auto rel = list_at(Rel, link);
		auto db  = db_of(rel);
		if (db->compute != am_task)
			continue;

		if (db == parent)
		{
			// db is a parent
			if (! parent_include)
				continue;
		} else
		{
			// db is a child
			if (! uuid_is(&db->config->id_parent, &parent->config->id))
				continue;
		}

		// skip if target relation does not exists
		if (! str_empty(&endpoint->rel))
		{
			auto ref = catalog_find(&db->catalog, REL_UNDEF, &endpoint->rel, false);
			if (! ref)
				continue;
		}

		// reset request
		buf_reset(&self->buf);
		unlock(&req->lock_db);

		// execute
		request_set(req, db, false);
		compute->iface->session_execute(self->session, req);
	}
}

static void
apply_execute(Apply* self, Action* action)
{
	// sync
	if (action->type == ACTION_SYNC)
		return;

	auto storage = share()->storage;
	auto catalog = &storage->catalog;
	auto db = catalog_find_db_by(catalog, &action->db, false);
	if (! db)
		return;

	// checkpoint
	if (action->type == ACTION_CHECKPOINT)
	{
		if (db->compute != am_task)
			return;
		auto lsn = *(uint64_t**)action->data;
		*lsn = storage_checkpoint_db(storage, db);
		return;
	}
	auto record = (Record*)action->data;

	// record (recover or repl)
	if (action->type == ACTION_RECORD)
	{
		if (db->compute != am_task)
			return;
		apply_record(self, db, record, REQUEST_REPLAY);
		return;
	}

	assert(action->type == ACTION_RUN);

	// PUBLISH, DEPLOY

	// per db
	if (record->flags & RECORD_PUBLISH_TO ||
	    record->flags & RECORD_DEPLOY_ON)
	{
		if (db->compute != am_task)
			return;
		apply_record(self, db, record, REQUEST_ACTION);
		return;
	}

	// per children (with or without parent)
	auto db_include = true;
	if (record->flags & RECORD_DEPLOY)
		db_include = false;
	apply_group(self, db, db_include, record);
}

static void
apply_main(void* arg)
{
	Apply* self = arg;

	// main
	auto bus = &runtime()->bus;
	auto sub = &self->sub;
	auto req = &self->req;
	for (;;)
	{
		auto action = bus_next(bus, sub);
		if (! action)
			break;

		// lock
		request_lock(req);

		auto on_error = error_catch (
			apply_execute(self, action)
		);
		if (on_error)
			bus_error(bus);

		request_reset(req, true);
		action_complete(action);
	}
}

void
apply_init(Apply* self, Compute* compute)
{
	self->worker_id = -1;
	self->session   = NULL;
	self->compute   = compute;
	subscriber_init(&self->sub);
	request_init(&self->req);
	buf_init(&self->buf);
}

void
apply_free(Apply* self)
{
	if (self->session)
	{
		self->compute->iface->session_free(self->session);
		self->session = NULL;
	}
	request_free(&self->req);
	buf_free(&self->buf);
}

void
apply_start(Apply* self)
{
	bus_attach(&runtime()->bus, &self->sub);

	auto compute = self->compute;
	auto iface   = self->compute->iface;
	if (! self->session)
		self->session = iface->session_create(compute, compute->iface_arg);

	self->worker_id = coroutine_create(apply_main, self);
}

void
apply_stop(Apply* self)
{
	bus_detach(&runtime()->bus, &self->sub);

	coroutine_wait(self->worker_id);
	self->worker_id = -1;
}
