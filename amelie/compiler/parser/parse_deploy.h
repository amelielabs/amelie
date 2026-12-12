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

typedef struct AstDeploy AstDeploy;

struct AstDeploy
{
	Ast  ast;
	Str  db;
	Str  stmt;
	From from;
};

static inline AstDeploy*
ast_deploy_of(Ast* ast)
{
	return (AstDeploy*)ast;
}

static inline AstDeploy*
ast_deploy_allocate(Block* block)
{
	AstDeploy* self;
	self = ast_allocate(0, sizeof(AstDeploy));
	from_init(&self->from, block);
	return self;
}

void parse_deploy(Stmt*);
