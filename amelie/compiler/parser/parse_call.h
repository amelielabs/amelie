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

typedef struct AstCall AstCall;

struct AstCall
{
	Ast       ast;
	Returning ret;
	Udf*      udf;
	Set*      args;
};

static inline AstCall*
ast_call_of(Ast* ast)
{
	return (AstCall*)ast;
}

static inline AstCall*
ast_call_allocate(void)
{
	AstCall* self;
	self = ast_allocate(KCALL, sizeof(AstCall));
	self->udf  = NULL;
	self->args = NULL;
	returning_init(&self->ret);
	return self;
}

void parse_call(Stmt*);
