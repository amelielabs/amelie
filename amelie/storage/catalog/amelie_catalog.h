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

// catalog
#include "catalog/ddl.h"
#include "catalog/catalog.h"

// tag
#include "catalog/tag_config.h"
#include "catalog/tag_op.h"
#include "catalog/tag.h"

// database
#include "catalog/db_config.h"
#include "catalog/db_op.h"
#include "catalog/db.h"

// table
#include "catalog/table_config.h"
#include "catalog/table_op.h"
#include "catalog/table.h"
#include "catalog/table_alter.h"
#include "catalog/table_index_create.h"
#include "catalog/table_index.h"

// udf
#include "catalog/udf_config.h"
#include "catalog/udf_op.h"
#include "catalog/udf.h"

// rel
#include "catalog/rel_op.h"
#include "catalog/rel.h"

// catalog
#include "catalog/cascade.h"
#include "catalog/describe.h"

// mcp
#include "catalog/mcp.h"

// execute
#include "catalog/execute.h"
