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

typedef struct AstTagCreate AstTagCreate;
typedef struct AstTagDrop   AstTagDrop;
typedef struct AstTagAlter  AstTagAlter;

struct AstTagCreate
{
	Ast        ast;
	bool       if_not_exists;
	TagConfig* config;
};

struct AstTagDrop
{
	Ast  ast;
	bool if_exists;
	Str  name;
};

enum
{
	TAG_ALTER_RENAME,
	TAG_ALTER_DESCRIPTION
};

struct AstTagAlter
{
	Ast  ast;
	bool if_exists;
	int  type;
	Str  name;
	Str  name_new;
	Str  description;
};

static inline AstTagCreate*
ast_tag_create_of(Ast* ast)
{
	return (AstTagCreate*)ast;
}

static inline AstTagCreate*
ast_tag_create_allocate(void)
{
	AstTagCreate* self;
	self = ast_allocate(0, sizeof(AstTagCreate));
	return self;
}

static inline AstTagDrop*
ast_tag_drop_of(Ast* ast)
{
	return (AstTagDrop*)ast;
}

static inline AstTagDrop*
ast_tag_drop_allocate(void)
{
	AstTagDrop* self;
	self = ast_allocate(0, sizeof(AstTagDrop));
	return self;
}

static inline AstTagAlter*
ast_tag_alter_of(Ast* ast)
{
	return (AstTagAlter*)ast;
}

static inline AstTagAlter*
ast_tag_alter_allocate(void)
{
	AstTagAlter* self;
	self = ast_allocate(0, sizeof(AstTagAlter));
	return self;
}

void parse_tag_create(Stmt*);
void parse_tag_drop(Stmt*);
void parse_tag_alter(Stmt*);
