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

typedef struct AstSend AstSend;

struct AstSend
{
	Ast     ast;
	Str     db;
	Str     rel;
	Str     sql;
	bool    values_with;
	AstList values;
	From    from;
};

static inline AstSend*
ast_send_of(Ast* ast)
{
	return (AstSend*)ast;
}

static inline AstSend*
ast_send_allocate(Block* block)
{
	AstSend* self;
	self = ast_allocate(0, sizeof(AstSend));
	from_init(&self->from, block);
	return self;
}

void parse_send(Stmt*, bool);
