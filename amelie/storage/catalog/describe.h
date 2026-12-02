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

void describe_text(Rel*, Buf*, int);
void describe(Rel*, Buf*, int);
void describe_catalog(Catalog*, Buf*);
void describe_catalog_global(Catalog*, Buf*);
