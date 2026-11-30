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

typedef struct AstNotify AstNotify;

struct AstNotify
{
	Ast  ast;
	Str  db;
	Str  rel;
	Set* values;
	From from;
};

static inline AstNotify*
ast_notify_of(Ast* ast)
{
	return (AstNotify*)ast;
}

static inline AstNotify*
ast_notify_allocate(Block* block)
{
	AstNotify* self;
	self = ast_allocate(0, sizeof(AstNotify));
	from_init(&self->from, block);
	return self;
}

void parse_notify(Stmt*);
