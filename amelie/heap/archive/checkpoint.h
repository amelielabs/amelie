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
	Volume*  volume_archive;
	uint64_t offset;
	uint64_t offset_archive;

	uint64_t lsn;
	char*    path;
	Buf*     schema;
	bool     full;
	PageMgr* page_mgr;
	Archive* archive;
};

void checkpoint_init(Checkpoint*, Archive*);
void checkpoint_free(Checkpoint*);
void checkpoint_prepare(Checkpoint*, PageMgr*, Buf*, bool);
void checkpoint(Checkpoint*);
