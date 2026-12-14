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

typedef struct AstLog AstLog;

struct AstLog
{
	Ast  ast;
	Ast* expr;
};

static inline AstLog*
ast_log_of(Ast* ast)
{
	return (AstLog*)ast;
}

static inline AstLog*
ast_log_allocate(void)
{
	AstLog* self = ast_allocate(0, sizeof(AstLog));
	return self;
}

void parse_log(Stmt*);
