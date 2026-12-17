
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
#include <amelie_compiler>
#include <amelie_compute.h>
#include <amelie_session.h>
#include <amelie_system.h>

static void
catalog_if_udf_compile(Catalog* catalog, Udf* udf)
{
	System* system = catalog->iface_arg;

	auto db = catalog_find_db(&system->storage.catalog, catalog->parent->name, true);
	Local local;
	local_init(&local);
	local.db      = db->config->name;
	local.time_us = time_us();
	local.limits  = &db->config->limits;

	auto program = program_allocate();
	errdefer(program_free, program);

	SetCache set_cache;
	set_cache_init(&set_cache);
	defer(set_cache_free, &set_cache);

	Compiler compiler;
	compiler_init(&compiler, &set_cache);
	defer(compiler_free, &compiler);
	compiler_set(&compiler, db, &local, program);

	// parse SQL statements
	compiler_parse_udf(&compiler, udf);

	// generate bytecode
	compiler_emit(&compiler);

	// assign udf program
	udf->data = program;
}

static void
catalog_if_udf_free(Udf* udf)
{
	Program* program = udf->data;
	if (! program)
		return;

	SetCache set_cache;
	set_cache_init(&set_cache);
	defer(set_cache_free, &set_cache);
	program_reset(program, &set_cache);
	program_free(program);

	udf->data = NULL;
}

static bool
catalog_if_udf_depends(Udf* udf, Str* name)
{
	Program* program = udf->data;
	assert(program);
	return access_find(&program->access, name) != NULL;
}

static void
catalog_if_open(Catalog* catalog)
{
	System* system = catalog->iface_arg;
	computes_open(&system->computes);
}

static void
catalog_if_attach(Catalog* catalog, Db* db)
{
	System* system = catalog->iface_arg;
	computes_attach(&system->computes, db);
}

static void
catalog_if_detach(Catalog* catalog, Db* db)
{
	System* system = catalog->iface_arg;
	computes_detach(&system->computes, db);
}

static CatalogIf catalog_if =
{
	.udf_compile = catalog_if_udf_compile,
	.udf_free    = catalog_if_udf_free,
	.udf_depends = catalog_if_udf_depends,
	.open        = catalog_if_open,
	.attach      = catalog_if_attach,
	.detach      = catalog_if_detach
};

static void*
compute_if_session_create(Compute* fe, void* arg)
{
	unused(fe);
	unused(arg);
	return session_create();
}

static void
compute_if_session_free(void* ptr)
{
	return session_free(ptr);
}

static bool
compute_if_session_execute(void* ptr, Request* request)
{
	return session_execute(ptr, request);
}

static ComputeIf compute_if =
{
	.session_create  = compute_if_session_create,
	.session_free    = compute_if_session_free,
	.session_execute = compute_if_session_execute
};

static void
system_on_server_connect(Server* server, Client* client)
{
	System* self = server->on_connect_arg;
	if (client->repl)
	{
		repl_connect(&self->repl, client);
		return;
	}

	// forward to next compute, client will be migrated if the
	// db does not match
	computes_connect(&self->computes, client);
}

static void
eval_if_create(Eval* self)
{
	self->state = system_eval_allocate();
	system_eval_create(self->state);
}

static void
eval_if_free(Eval* self)
{
	system_eval_free(self->state);
	self->state = NULL;
}

static void
eval_if_execute(Eval* self, Str* db, Str* command)
{
	system_eval(self->state, db, command);
}

static EvalIf eval_if =
{
	.create  = eval_if_create,
	.free    = eval_if_free,
	.execute = eval_if_execute
};

static void
system_ctl_state_write(void* arg)
{
	system_state_write(arg);
}

static void
system_ctl_state_read(void* arg, Buf* buf)
{
	system_state_create(arg, buf);
}

System*
system_create(void)
{
	System* self = am_malloc(sizeof(System));

	// set runtime control
	auto control = &self->runtime_if;
	control->state_write     = system_ctl_state_write;
	control->state_read      = system_ctl_state_read;
	control->arg             = self;
	runtime()->iface         = control;

	// prepare shared context
	auto share = &self->share;
	share->commit         = &self->commit;
	share->repl           = &self->repl;
	share->functions      = &self->functions;
	share->storage        = &self->storage;

	// share shared context globally
	am_share = share;

	// server
	servers_init(&self->servers, system_on_server_connect, self);

	// compute
	computes_init(&self->computes);

	// transactions
	commit_init(&self->commit, &self->storage);

	// vm
	functions_init(&self->functions);

	// storage
	storage_init(&self->storage, &catalog_if, &eval_if, self);

	// replication
	repl_init(&self->repl, &self->storage);
	return self;
}

void
system_free(System* self)
{
	repl_free(&self->repl);
	commit_free(&self->commit);
	storage_free(&self->storage);
	functions_free(&self->functions);
	servers_free(&self->servers);
	am_free(self);
}

static void
system_recover(System* self, bool bootstrap)
{
	info("");

	// set system recover state
	state_recover_set(RECOVER_CHECKPOINT);

	// open databases
	storage_start(&self->storage, bootstrap);

	state_recover_set(RECOVER_WAL);

	// replay wals
	Recover recover;
	recover_init(&recover, &self->storage, false);
	defer(recover_free, &recover);
	recover_wal(&recover);
	info("");

	// wait for compute sync
	bus_sync(&runtime()->bus);

	state_recover_set(RECOVER_NONE);
}

void
system_start(System* self, bool bootstrap)
{
	// hello
	auto version = &config()->version;
	info("amelie {str}", version);

	// save system state on bootstrap
	if (bootstrap)
		control_state_write();

	if (bootstrap || config()->log_options)
	{
		info("");
		opts_print(&config()->opts);
	}

	// configure server early
	servers_open(&self->servers);

	// register builtin functions
	fn_register(&self->functions);

	// start computes
	computes_start(&self->computes, &compute_if, self,
	               config()->compute);

	// start commit worker
	commit_start(&self->commit);

	// do parallel recover of catalog and wal
	system_recover(self, bootstrap);

	// start storage service
	service_start(&self->storage.service);

	// configure system and replicas
	system_state_read(self);

	// start servers
	servers_start(&self->servers);

	// start repl
	repl_start(&self->repl);

	info("");
}

void
system_stop(System* self)
{
	info("");
	info("received shutdown request");

	// stop servers
	servers_stop(&self->servers);

	// stop replication
	repl_stop(&self->repl);

	// wait for compute sync
	bus_sync(&runtime()->bus);

	// stop computes
	computes_stop(&self->computes);

	// stop commit worker
	commit_stop(&self->commit);

	// stop storage
	storage_stop(&self->storage);
}

static void
system_rpc(Rpc* rpc, void* arg)
{
	System* self = arg;
	switch (rpc->msg.id) {
	case MSG_SHOW_METRICS:
	{
		Buf** buf = rpc->arg;
		system_metrics(self, *buf);
		break;
	}
	default:
		break;
	}
}

void
system_main(System* self)
{
	for (;;)
	{
		auto msg = task_recv();
		if (msg->id == MSG_STOP)
			break;

		// checkpoint
		if (msg->id == MSG_CHECKPOINT)
		{
			service_checkpoint(&self->storage.service);
			continue;
		}

		// rpc
		auto rpc = rpc_of(msg);
		rpc_execute(rpc, system_rpc, self);
	}
}
