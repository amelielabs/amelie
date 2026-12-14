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

typedef struct PageMgr PageMgr;

struct PageMgr
{
	PageArena* current;
	PageArena* list;
	Page*      list_free;
	int        count;
	int        count_free;
	int        count_arena;
	uint64_t   usage;
};

void  page_mgr_init(PageMgr*);
void  page_mgr_free(PageMgr*);
Page* page_mgr_create(PageMgr*, int);
Page* page_mgr_pop(PageMgr*);
void  page_mgr_push(PageMgr*, Page*);
void  page_mgr_status(PageMgr*, Buf*);
