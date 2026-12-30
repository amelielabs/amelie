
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

static void
cmd_start(Main* self)
{
	// amelie start <path> [options]

	// ensure path is set
	auto path = &self->endpoint.path;
	if (str_empty(path))
		error("path is not defined");

	// start the database
	system_runtime_main(path->pos, self->argc, self->argv);
}

static void
cmd_stop(Main* self)
{
	// amelie stop <path>

	// <path>/pid
	auto path = &self->endpoint.path;
	if (str_empty(path))
		error("path is not defined");

	auto buf = file_import("{str}/amelie.pid", path);
	defer_buf(buf);

	// read pid value
	Str pid_str;
	buf_str(buf, &pid_str);
	uint64_t pid = -1;
	if (str_u64(&pid_str, &pid) == -1)
		error("invalid pid file");

	// signal
	kill(pid, SIGINT);
}

extern void cmd_copy(Main*);
extern void cmd_bench(Main*);
extern void cmd_test(Main*);
extern void cmd_dst(Main*);

MainCmd
main_cmds[] =
{
	// server
	{ cmd_start, false, true,  false, "start", "Start database"                    },
	{ cmd_stop,  false, true,  false, "stop",  "Stop database"                     },

	// client
	{ main_cli,  true,  true,  true,  "cli",   "Open interactive console"          },
	{ cmd_copy,  true,  true,  true,  "copy",  "Copy data files into the database" },
	{ cmd_bench, true,  true,  true,  "bench", "Run benchmarks"                    },
	{ cmd_test,  false, false, false, "test",  "Run tests"                         },
	{ cmd_dst,   false, false, false, "dst",   "Run deterministic simulation"      },
	{ NULL,      false, false, false,  NULL,    NULL                               },
};
