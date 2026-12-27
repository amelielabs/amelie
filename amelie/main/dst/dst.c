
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

#include <amelie>
#include <amelie_main.h>
#include <amelie_main_dst.h>

static inline int
dst_sh(const char* fmt, ...)
{
	va_list args;
	va_start(args, fmt);
	char cmd[PATH_MAX];
	formatv(cmd, sizeof(cmd), fmt, args);
	int rc = system(cmd);
	va_end(args);
	return rc;
}

void
dst_init(Dst* self)
{
	self->step        = 0;
	self->dbs_seq   = 0;
	self->dbs_count = 0;
	list_init(&self->dbs);
	runtime_init(&self->runtime);
	opts_init(&self->opts);
	dst_stat_init(&self->stats);
	buf_init(&self->payload);

	OptsDef defs[] =
	{
		{ "dir",        OPT_STRING, OPT_C,       &self->opt_dir,        "_output", 0          },
		{ "seed",       OPT_U64,    OPT_C,       &self->opt_seed,       NULL,      0          },
		{ "databases",  OPT_U32,    OPT_C|OPT_Z, &self->opt_dbs,        NULL,      1000       },
		{ "steps",      OPT_U32,    OPT_C|OPT_Z, &self->opt_steps,      NULL,      10000      },
		{ "keys",       OPT_U32,    OPT_C|OPT_Z, &self->opt_keys,       NULL,      1000       },
		{ "payload",    OPT_U32,    OPT_C|OPT_Z, &self->opt_payload,    NULL,      512        },
		{ "rels",       OPT_U32,    OPT_C|OPT_Z, &self->opt_rels,       NULL,      10         },
		{ "sync",       OPT_U32,    OPT_C|OPT_Z, &self->opt_sync,       NULL,      1000       },
		{ "restart",    OPT_U32,    OPT_C|OPT_Z, &self->opt_restart,    NULL,      3000       },
		{ "checkpoint", OPT_U32,    OPT_C|OPT_Z, &self->opt_checkpoint, NULL,      9000       },
		{ "backup",     OPT_U32,    OPT_C|OPT_Z, &self->opt_backup,     NULL,      20000      },
		{ "ddl",        OPT_U32,    OPT_C|OPT_Z, &self->opt_ddl,        NULL,      6000       },
		{ "ddl_db",     OPT_U32,    OPT_C|OPT_Z, &self->opt_ddl_db,     NULL,      25000      },
		{ "bp",         OPT_U32,    OPT_C,       &self->opt_bp,         NULL,      UINT32_MAX },
		{ "track_key",  OPT_U32,    OPT_C,       &self->opt_track_key,  NULL,      UINT32_MAX },
	};
	opts_define(&self->opts, defs, 15);
}

void
dst_free(Dst* self)
{
	list_foreach_safe(&self->dbs)
	{
		auto db = list_at(DstDb, link);
		dst_db_free(db);
	}
	opts_free(&self->opts);
	runtime_free(&self->runtime);
	buf_free(&self->payload);
}

static void
dst_cleanup(Dst* self)
{
	auto dir = &self->opt_dir;
	if (fs_exists("{str}", dir))
		dst_sh("rm -rf '{str}'", dir);
}

static void
dst_configure(Dst* self)
{
	// create directory
	auto dir = &self->opt_dir;
	dst_sh("mkdir {str}", dir);

	// set logger
	auto logger = &runtime()->logger;
	logger_set_enable(logger, true);
	logger_set_stdout(logger, true);
	logger_set_stdout_lf(logger, true);
	char path[PATH_MAX];
	format(path, sizeof(path), "{str}/log", dir);
	logger_open(logger, path);

	// prepare payload
	auto payload = &self->payload;
	auto payload_size = self->opt_payload;
	buf_reserve(payload, payload_size);
	memset(payload->start, 'x', payload_size);

	// create databases
	for (auto i = 0; i < (int)self->opt_dbs; i++)
	{
		auto db = dst_db_allocate(self, self->dbs_seq++);
		list_append(&self->dbs, &db->link);
		self->dbs_count++;
	}
}

static void
dst_open(Dst* self)
{
	// start instance
	char path[PATH_MAX];
	format(path, sizeof(path), "./{str}/env", &self->opt_dir);

	int   argc = 12;
	char* argv[18] =
	{
		"amelie",
		"start",
		path,
		"--log_enable=true",
		"--log_stdout=false",
		"--log_options=true",
		"--timezone=UTC",
		"--wal_sync_create=false",
		"--wal_sync_close=false",
		"--wal_sync_write=false",
		"--wal_sync_bg=false",
		"--storage_sync=false"
	};
	int rc = runtime_start(&self->runtime, main_runtime, NULL, argc, argv);
	if (rc == -1)
		error("failed to open instance");
}

static void
dst_close(Dst* self)
{
	list_foreach(&self->dbs)
	{
		auto db = list_at(DstDb, link);
		dst_db_close(db);
	}
	runtime_stop(&self->runtime);
	runtime_free(&self->runtime);
	runtime_init(&self->runtime);
}

static void
dst_restart(Dst* self)
{
	info("[{u64}] RESTART", self->step);
	dst_stat(&self->stats, DST_STAT_RESTART);

	dst_close(self);
	dst_open(self);

	// reconnect
	list_foreach(&self->dbs)
	{
		auto db = list_at(DstDb, link);
		dst_db_connect(db);
	}
}

static bool
dst_execute_cmd(Dst* self, Client* client, bool print, bool can_fail, Str* cmd)
{
	if (print)
		info("[{u64}] ({str}) {str}", self->step, &client->endpoint->db, cmd);

	dst_stat(&self->stats, DST_STAT_SQL);

	// breakpoint
	if (self->step == (int)self->opt_bp)
		raise(SIGTRAP);

	auto code = client_execute(client, cmd, NULL);
	if (code < 400)
		return true;

	// error
	if (can_fail)
		return false;

	info("[{u64}] ({str}) {str}", self->step, &client->endpoint->db, cmd);

	auto reply = &client->reply;
	if (buf_empty(&reply->content))
		error("[{u64}] ({str}) {str}", self->step,
		      &client->endpoint->db, &reply->options[HTTP_MSG]);

	error("[{u64}] ({str}) {buf}", self->step,
	      &client->endpoint->db, &reply->content);

	return false;
}

void
dst_execute(Dst* self, Client* client, char* fmt, ...)
{
	va_list args;
	va_start(args, fmt);
	char msg[1024];
	auto msg_size = formatv(msg, sizeof(msg), fmt, args);
	va_end(args);

	Str cmd;
	str_set(&cmd, msg, msg_size);
	dst_execute_cmd(self, client, false, false, &cmd);
}

bool
dst_execute_log(DstDb* self)
{
	auto print = false;
	auto dst = self->dst;
	auto track_key = dst->opt_track_key;
	if (track_key != UINT32_MAX)
		print = dst_log_include(&self->log, track_key);

	Str cmd;
	buf_str(&self->log.sql, &cmd);
	return dst_execute_cmd(dst, self->client, print, true, &cmd);
}

static void
dst_bootstrap(Dst* self)
{
	char path[PATH_MAX];
	format(path, sizeof(path), "./{str}/env", &self->opt_dir);

	// connect (system)
	Endpoint endpoint;
	endpoint_init(&endpoint);
	defer(endpoint_free, &endpoint);
	str_assign_cstr(&endpoint.path, path);

	auto client = client_allocate();
	defer(client_free, client);
	client_set_endpoint(client, &endpoint);
	client_connect(client);

	// create dbs and relations
	list_foreach(&self->dbs)
	{
		auto db = list_at(DstDb, link);
		dst_execute(self, client, "CREATE DATABASE db_{u64}", db->id);
		dst_stat(&self->stats, DST_STAT_CREATE_DATABASE);
		dst_db_connect(db);

		// table
		dst_db_create(db, DST_REL_TABLE);

		// table vector
		dst_db_create(db, DST_REL_TABLE_VECTOR);
	}
}

static void
dst_checkpoint(Dst* self)
{
	info("[{u64}] CHECKPOINT", self->step);
	dst_stat(&self->stats, DST_STAT_CHECKPOINT);

	char path[PATH_MAX];
	format(path, sizeof(path), "./{str}/env", &self->opt_dir);

	// connect (system)
	Endpoint endpoint;
	endpoint_init(&endpoint);
	defer(endpoint_free, &endpoint);
	str_assign_cstr(&endpoint.path, path);

	auto client = client_allocate();
	defer(client_free, client);
	client_set_endpoint(client, &endpoint);
	client_connect(client);

	dst_execute(self, client, "CHECKPOINT");
}

static void
dst_backup(Dst* self)
{
	info("[{u64}] BACKUP", self->step);
	dst_stat(&self->stats, DST_STAT_BACKUP);

	auto dir = &self->opt_dir;
	char path[PATH_MAX];
	format(path, sizeof(path), "./{str}/env", dir);

	// connect (system)
	Endpoint endpoint;
	endpoint_init(&endpoint);
	defer(endpoint_free, &endpoint);
	str_assign_cstr(&endpoint.path, path);

	auto client = client_allocate();
	defer(client_free, client);
	client_set_endpoint(client, &endpoint);
	client_connect(client);

	// create backup
	unused(self);
	dst_execute(self, client, "BACKUP ID '00000000-0000-0000-0000-000000000000'");
	client_close(client);

	// restart into backup
	info("[{u64}] RESTORE", self->step);
	dst_close(self);

	dst_sh("mv {str}/env/backup/00000000-0000-0000-0000-000000000000 {str}/backup", dir, dir);
	dst_sh("mv {str}/env {str}/origin", dir, dir);
	dst_sh("mv {str}/backup {str}/env", dir, dir);

	dst_open(self);

	// reconnect
	list_foreach(&self->dbs)
	{
		auto db = list_at(DstDb, link);
		dst_db_connect(db);
	}

	// validate after restart
	dst_validate(self);

	// cleanup
	dst_sh("rm -rf {str}/origin", dir);
}

void
dst_run(Dst* self)
{
	// cleanup
	dst_cleanup(self);

	// create repo
	dst_configure(self);
	dst_open(self);

	// set seed
	auto random = &am_task->random;
	auto seed = self->opt_seed;
	if (! seed)
		seed = random->seed[0];
	random->seed[0] = seed;
	random->seed[1] = seed;

	// hello
	info("amelie dst (deterministic simulation)");
	info("");
	info("seed:      {u64}", seed);
	info("databases: {d}", (int)self->opt_dbs);
	info("");

	// create dbs and relations
	dst_bootstrap(self);

	// main loop
	auto sync       = (int)self->opt_sync;
	auto restart    = (int)self->opt_restart;
	auto checkpoint = (int)self->opt_checkpoint;
	auto backup     = (int)self->opt_backup;
	auto ddl        = (int)self->opt_ddl;
	auto ddl_db     = (int)self->opt_ddl_db;
	auto steps      = (int)self->opt_steps;
	while (self->step < steps)
	{
		auto db_order = random_generate(&am_task->random) % self->dbs_count;
		auto db = dst_db(self, db_order);
		if (! db->rels_count)
			dst_step_ddl(db);

		dst_step(db);

		if (self->step > 0)
		{
			// ddl
			if (self->step % ddl_db == 0)
				dst_step_ddl_db(db);
			else
			if (self->step % ddl == 0)
				dst_step_ddl(db);

			// backup
			if (self->step % backup == 0)
				dst_backup(self);

			// checkpoint
			if (self->step % checkpoint == 0)
				dst_checkpoint(self);

			// restart
			if (self->step % restart == 0)
			{
				dst_restart(self);
				dst_validate(self);
			}

			// validate
			if (self->step % sync == 0)
				dst_validate(self);
		}

		self->step++;
	}

	// validate
	dst_validate(self);

	dst_restart(self);
	dst_validate(self);
	dst_close(self);

	// cleanup
	dst_cleanup(self);

	// print
	info("");
	dst_stat_print(&self->stats);
}
