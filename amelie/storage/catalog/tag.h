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

typedef struct Tag Tag;

struct Tag
{
	Rel        rel;
	TagConfig* config;
	int        refs;
};

bool tag_create(Catalog*, Tr*, TagConfig*, bool);

always_inline static inline Tag*
tag_of(Rel* self)
{
	return (Tag*)self;
}
