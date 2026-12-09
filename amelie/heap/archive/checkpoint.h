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
	uint64_t lsn;
	Buf*     schema;
	bool     full;
	char*    path;
	PageMgr* page_mgr;
	Archive* archive;
};

void checkpoint_init(Checkpoint*, Archive*);
void checkpoint_free(Checkpoint*);
void checkpoint_prepare(Checkpoint*, PageMgr*, Buf*, bool);
void checkpoint(Checkpoint*);
