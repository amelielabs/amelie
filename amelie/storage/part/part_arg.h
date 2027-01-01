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

typedef struct PartArg PartArg;

struct PartArg
{
	Rel*       rel;
	Uuid*      rel_id;
	Columns*   columns;
	Limits*    limits;
	bool       append_only;
	Retention* retention;
	PageMgr*   page_mgr;
};
