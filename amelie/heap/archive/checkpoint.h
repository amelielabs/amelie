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

typedef struct Checkpoint Checkpoint;

struct Checkpoint
{
	Volume*  volume;
	uint64_t volume_offset;
	uint64_t lsn;
	uint64_t lsn_step;
	File     schema;
	Buf      schema_buf;
	Archive* archive;
};

void checkpoint_init(Checkpoint*, Archive*);
void checkpoint_free(Checkpoint*);
bool checkpoint_begin(Checkpoint*, uint64_t, bool);
void checkpoint_end(Checkpoint*);
void checkpoint_abort(Checkpoint*);
void checkpoint_add(Checkpoint*, Page*);
