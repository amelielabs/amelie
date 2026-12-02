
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

#include <amelie_runtime>
#include <amelie_server>
#include <amelie_heap>
#include <amelie_storage>
#include <amelie_repl>
#include <amelie_vm>
#include <amelie_parser.h>

void
parse_tag_create(Stmt* self)
{
	// CREATE TAG [IF NOT EXISTS] name
	// [ID]
	// [DESCRIPTION]
	auto stmt = ast_tag_create_allocate();
	self->ast = &stmt->ast;

	// if not exists
	stmt->if_not_exists = parse_if_not_exists(self);

	// create tag config
	auto config = tag_config_allocate();
	stmt->config = config;

	// name
	auto name = stmt_expect(self, KNAME);
	tag_config_set_name(config, &name->string);

	// set id
	Uuid id;
	uuid_init(&id);
	auto local = self->parser->local;
	uuid_generate(&id, &local->random, local->time_ms);
	tag_config_set_id(config, &id);

	// set options
	for (;;)
	{
		// name value
		auto name = stmt_next_shadow(self);
		if (name->id != KNAME)
		{
			stmt_push(self, name);
			break;
		}

		// ID string
		if (str_is_case(&name->string, "id", 2))
		{
			auto value = stmt_expect(self, KSTRING);
			Uuid id;
			uuid_init(&id);
			if (uuid_set_nothrow(&id, &value->string) == -1)
				stmt_error(self, value, "failed to parse uuid");
			tag_config_set_id(config, &id);
			continue;
		}

		// DESCRIPTION string
		if (str_is_case(&name->string, "description", 11))
		{
			auto text = stmt_expect(self, KSTRING);
			tag_config_set_description(config, &text->string);
			continue;
		}

		stmt_error(self, name, "unrecognized option");
	}
}

void
parse_tag_drop(Stmt* self)
{
	// DROP TAG [IF EXISTS] name
	auto stmt = ast_tag_drop_allocate();
	self->ast = &stmt->ast;

	// if exists
	stmt->if_exists = parse_if_exists(self);

	// name
	auto name = stmt_expect(self, KNAME);
	stmt->name = name->string;

	// [CASCADE]
	stmt_if(self, KCASCADE);
}

void
parse_tag_alter(Stmt* self)
{
	// ALTER TAG [IF EXISTS] name RENAME name
	// ALTER TAG [IF EXISTS] name DESCRIPTION value
	auto stmt = ast_tag_alter_allocate();
	self->ast = &stmt->ast;

	// if exists
	stmt->if_exists = parse_if_exists(self);

	// name
	auto name = stmt_expect(self, KNAME);
	stmt->name = name->string;

	// RENAME | DESCRIPTION
	if (stmt_if(self, KRENAME))
	{
		// RENAME
		stmt->type = TAG_ALTER_RENAME;

		// TO
		stmt_expect(self, KTO);

		// name
		name = stmt_expect(self, KNAME);
		stmt->name_new = name->string;
	} else
	if (stmt_if(self, KDESCRIPTION))
	{
		auto text = stmt_expect(self, KSTRING);
		stmt->type = TAG_ALTER_DESCRIPTION;
		stmt->description = text->string;
	} else
	{
		stmt_error(self, NULL, "operation name expected");
	}
}
