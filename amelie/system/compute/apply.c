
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
apply_record(Apply* self, Db* db, Record* record, bool replay)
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
	req->replay = replay;
	if (! replay)
		req->execute = true;

	// execute
	compute->iface->session_execute(self->session, req);
}

static void
apply_execute(Apply* self, Action* action)
{
	// sync
	if (action->type == ACTION_SYNC)
		return;

	auto storage = share()->storage;
	auto catalog = &storage->catalog;
	auto rel = catalog_find_by(catalog, REL_UNDEF, &action->db, false);
	if (! rel)
		return;

	// checkpoint
	if (action->type == ACTION_CHECKPOINT)
	{
		auto db = db_of(rel);
		if (db->compute != am_task)
			return;
		storage_checkpoint_db(storage, db);
		auto lsn = *(uint64_t**)action->data;
		*lsn = db->checkpoints.current->id;
		return;
	}
	auto record = (Record*)action->data;

	// execute tag
	if (rel->type == REL_TAG)
	{
		auto tag = tag_of(rel);
		auto pos = (Rel**)tag->refs.start;
		auto end = (Rel**)tag->refs.position;
		for (; pos < end; pos++)
		{
			auto db = db_of(*pos);
			if (db->compute == am_task)
				apply_record(self, db, record, false);
		}
		return;
	}

	// recovery or execute
	auto db = db_of(rel);
	if (db->compute != am_task)
		return;
	auto is_replay = action->type == ACTION_RECORD;
	apply_record(self, db, record, is_replay);
}

static void
apply_main(void* arg)
{
	Apply* self = arg;

	// main
	auto service = &share()->storage->service;
	auto sub     = &self->sub;
	auto req     = &self->req;
	for (;;)
	{
		auto action = service_next(service, sub);
		if (! action)
			break;

		// lock
		request_lock(req);

		auto on_error = error_catch (
			apply_execute(self, action)
		);
		if (on_error)
			service_error(service);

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
	service_attach(&share()->storage->service, &self->sub);

	auto compute = self->compute;
	auto iface   = self->compute->iface;
	if (! self->session)
		self->session = iface->session_create(compute, compute->iface_arg);

	self->worker_id = coroutine_create(apply_main, self);
}

void
apply_stop(Apply* self)
{
	service_detach(&share()->storage->service, &self->sub);

	coroutine_wait(self->worker_id);
	self->worker_id = -1;
}
