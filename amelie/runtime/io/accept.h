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

typedef struct Accept Accept;

struct Accept
{
	Fd      fd;
	Poller* poller;
};

void accept_init(Accept*);
void accept_start(Accept*, int, struct sockaddr*);
void accept_stop(Accept*);
int  accept_next(Accept*);
