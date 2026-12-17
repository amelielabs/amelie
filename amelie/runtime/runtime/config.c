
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

#include <amelie_base.h>
#include <amelie_io.h>
#include <amelie_lib.h>
#include <amelie_data.h>
#include <amelie_bus.h>
#include <amelie_runtime.h>

void
config_init(Config* self)
{
	memset(self, 0, sizeof(*self));
	opts_init(&self->opts);
}

void
config_free(Config* self)
{
	opts_free(&self->opts);
}

void
config_prepare(Config* self)
{
	OptsDef defs[29] =
	{
		{ "version",                 OPT_STRING, OPT_C,                   &self->version,                 AMELIE_VERSION,   0                   },
		{ "uuid",                    OPT_UUID,   OPT_C,                   &self->uuid,                    NULL,             0                   },
		{ "timezone",                OPT_STRING, OPT_C,                   &self->timezone,                NULL,             0                   },
		{ "daemon",                  OPT_BOOL,   OPT_C|OPT_H|OPT_E,       &self->daemon,                  NULL,             false               },
		// log
		{ "log_enable",              OPT_BOOL,   OPT_C,                   &self->log_enable,              NULL,             true                },
		{ "log_file",                OPT_BOOL,   OPT_C,                   &self->log_file,                NULL,             true                },
		{ "log_stdout",              OPT_BOOL,   OPT_C,                   &self->log_stdout,              NULL,             true                },
		{ "log_stdout_time",         OPT_BOOL,   OPT_C,                   &self->log_stdout_time,         NULL,             true                },
		{ "log_connections",         OPT_BOOL,   OPT_C,                   &self->log_connections,         NULL,             false               },
		{ "log_options",             OPT_BOOL,   OPT_C,                   &self->log_options,             NULL,             false               },
		// wal
		{ "wal_crc",                 OPT_BOOL,   OPT_C,                   &self->wal_crc,                 NULL,             true                },
		{ "wal_sync_create",         OPT_BOOL,   OPT_C,                   &self->wal_sync_create,         NULL,             true                },
		{ "wal_sync_close",          OPT_BOOL,   OPT_C,                   &self->wal_sync_close,          NULL,             true                },
		{ "wal_sync_write",          OPT_BOOL,   OPT_C,                   &self->wal_sync_write,          NULL,             false               },
		{ "wal_sync_interval",       OPT_STRING, OPT_C,                   &self->wal_sync_interval,       "1 sec",          0                   },
		{ "wal_sync_bg",             OPT_BOOL,   OPT_C,                   &self->wal_sync_bg,             NULL,             true                },
		{ "wal_size",                OPT_U32,    OPT_C,                   &self->wal_size,                NULL,             67108864            },
		{ "wal_rewind",              OPT_BOOL,   OPT_C|OPT_E,             &self->wal_rewind,              NULL,             false               },
		{ "wal_rewind_pos",          OPT_U64,    OPT_C|OPT_E,             &self->wal_rewind_pos,          NULL,             0                   },
		// storage
		{ "storage_crc",             OPT_BOOL,   OPT_C,                   &self->storage_crc,             NULL,             true                },
		{ "storage_compression",     OPT_STRING, OPT_C,                   &self->storage_compression,     "zstd",           0                   },
		{ "storage_sync",            OPT_BOOL,   OPT_C,                   &self->storage_sync,            NULL,             true                },
		{ "checkpoint",              OPT_U32,    OPT_C,                   &self->checkpoint,              NULL,             10                  },
		{ "checkpoint_full",         OPT_U32,    OPT_C,                   &self->checkpoint_full,         NULL,             10                  },
		// compute
		{ "compute",                 OPT_U32,    OPT_C|OPT_Z,             &self->compute,                 NULL,             1                   },
		// replication
		{ "repl_readahead",          OPT_U32,    OPT_C|OPT_Z,             &self->repl_readahead,          NULL,             256 * 1024          },
		{ "repl_reconnect_ms",       OPT_U32,    OPT_C,                   &self->repl_reconnect_ms,       NULL,             3000                },
		// network
		{ "recv",                    OPT_U32,    OPT_C,                   &self->recv,                    NULL,             1 * 1024 * 1024     },
		{ "listen",                  OPT_JSON,   OPT_C|OPT_H,             &self->listen,                  NULL,             0                   },
	};
	opts_define(&self->opts, defs, 29);
}

void
config_save(Config* self, const char* path)
{
	// get a list of options
	auto buf = buf_create();
	defer_buf(buf);
	opts_list_persistent(&self->opts, buf);

	// convert to json
	Buf text;
	buf_init(&text);
	defer_buf(&text);
	uint8_t* pos = buf->start;
	json_export_pretty(&text, NULL, &pos);

	// create config file
	File file;
	file_init(&file);
	defer(file_close, &file);
	file_open_as(&file, path, O_CREAT|O_RDWR, 0644);
	file_write_buf(&file, &text);
}

void
config_open(Config* self, const char* path)
{
	auto buf = file_import("{s}", path);
	defer_buf(buf);
	Str options;
	str_init(&options);
	buf_str(buf, &options);
	opts_set(&self->opts, &options);
}
