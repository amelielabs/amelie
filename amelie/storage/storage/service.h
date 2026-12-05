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

typedef struct Service Service;
typedef struct Storage Storage;

struct Service
{
	int      interval_us;
	int64_t  coroutine_id;
	Storage* storage;
};

void service_init(Service*, Storage*);
void service_start(Service*);
void service_stop(Service*);
