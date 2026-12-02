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

typedef struct AstExecute AstExecute;

struct AstExecute
{
	Ast     ast;
	Str     db;
	Str     rel;
	Str     sql;
	bool    values_with;
	AstList values;
	From    from;
};

static inline AstExecute*
ast_execute_of(Ast* ast)
{
	return (AstExecute*)ast;
}

static inline AstExecute*
ast_execute_allocate(Block* block)
{
	AstExecute* self;
	self = ast_allocate(0, sizeof(AstExecute));
	from_init(&self->from, block);
	return self;
}

void parse_execute(Stmt*, bool);
