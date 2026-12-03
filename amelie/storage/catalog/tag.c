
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
#include <amelie_heap>
#include <amelie_transaction.h>
#include <amelie_part.h>
#include <amelie_catalog.h>

static inline void
tag_free(Tag* self, bool drop)
{
	unused(drop);
	buf_free(&self->refs);
	if (self->config)
		tag_config_free(self->config);
	am_free(self);
}

static inline void
tag_show(Tag* self, Buf* buf, int flags)
{
	if (flags_has(flags, FCREATE))
		describe(&self->rel, buf, flags);
	else
		tag_config_write(self->config, buf, flags);
}

static inline Tag*
tag_allocate(TagConfig* config)
{
	auto self = (Tag*)am_malloc(sizeof(Tag));
	self->config = tag_config_copy(config);
	buf_init(&self->refs);

	// set relation
	auto rel = &self->rel;
	rel_init(rel, REL_TAG);
	rel_set_id(rel, &self->config->id);
	rel_set_name(rel, &self->config->name);
	rel_set_description(rel, &self->config->description);
	rel_set_show(rel, (RelShow)tag_show);
	rel_set_free(rel, (RelFree)tag_free);
	return self;
}

bool
tag_create(Catalog*   self,
           Tr*        tr,
           TagConfig* config,
           bool       if_not_exists)
{
	// PERM_CREATE_TAG
	check_permission(tr, PERM_CREATE_TAG);

	// make sure tag does not exists
	auto rel = catalog_find(self, REL_UNDEF, &config->name, false);
	if (rel)
	{
		if (! if_not_exists)
			error("relation '{str}': already exists", &config->name);
		return false;
	}

	// make sure tag id is unique
	auto rel_id = catalog_find_by(self, REL_UNDEF, &config->id, false);
	if (rel_id)
		error("relation '{str}': conflict by uuid with existing relation",
		       rel_id->name);

	// allocate tag
	auto tag = tag_allocate(config);

	// update tags
	rels_create(&self->rels, tr, &tag->rel);
	return true;
}
