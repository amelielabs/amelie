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

typedef struct AstTokenCreate AstTokenCreate;

struct AstTokenCreate
{
	Ast       ast;
	Grants    grants;
	Ast*      expire;
	Returning ret;
};

static inline AstTokenCreate*
ast_token_create_of(Ast* ast)
{
	return (AstTokenCreate*)ast;
}

static inline AstTokenCreate*
ast_token_create_allocate(void)
{
	AstTokenCreate* self;
	self = ast_allocate(0, sizeof(AstTokenCreate));
	returning_init(&self->ret);
	return self;
}

void parse_token_create(Stmt*);
