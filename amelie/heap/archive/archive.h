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

typedef struct Archive Archive;

struct Archive
{
	Volume* checkpoint;
	List    list;
	int     list_count;
};

void archive_init(Archive*);
void archive_free(Archive*);
void archive_open(Archive*);
void archive_close(Archive*);
void archive_gc(Archive*);
void archive_backup(Archive*, char*);
void archive_add(Archive*, Volume*);
Volume*
archive_find(Archive*, uint64_t);
