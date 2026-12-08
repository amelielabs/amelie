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

typedef struct Volume  Volume;
typedef struct Archive Archive;

struct Volume
{
	uint64_t id;
	bool     full;
	File     file;
	List     link;
};

struct Archive
{
	Volume* current;
	List    list;
	int     list_count;
	Uuid    id;
};

void    archive_init(Archive*, Uuid*);
void    archive_free(Archive*);
void    archive_open(Archive*);
void    archive_close(Archive*);
void    archive_gc(Archive*);
void    archive_drop(Uuid*);
void    archive_backup(Archive*, char*);
Volume* archive_add(Archive*, uint64_t, bool);
Volume* archive_find(Archive*, uint64_t);
