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

typedef struct CheckpointsRef CheckpointsRef;
typedef struct Checkpoints    Checkpoints;

struct CheckpointsRef
{
	uint64_t id;
	bool     full;
	File     file;
	List     link;
};

struct Checkpoints
{
	CheckpointsRef* current;
	List            list;
	int             list_count;
	Uuid            id;
};

void checkpoints_init(Checkpoints*, Uuid*);
void checkpoints_free(Checkpoints*);
void checkpoints_open(Checkpoints*);
void checkpoints_close(Checkpoints*);
void checkpoints_gc(Checkpoints*);
void checkpoints_drop(Uuid*);
void checkpoints_backup(Checkpoints*, char*);
CheckpointsRef*
checkpoints_add(Checkpoints*, uint64_t, bool);
CheckpointsRef*
checkpoints_find(Checkpoints*, uint64_t);
