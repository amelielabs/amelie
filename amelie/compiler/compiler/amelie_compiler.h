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

// register mapping
#include "compiler/rmap.h"

// compiler
#include "compiler/compiler.h"
#include "compiler/compiler_op.h"

// emit
#include "compiler/emit.h"
#include "compiler/emit_control.h"
#include "compiler/emit_expr.h"
#include "compiler/emit_insert.h"
#include "compiler/emit_update.h"
#include "compiler/emit_delete.h"
#include "compiler/emit_select.h"
#include "compiler/emit_matching.h"
#include "compiler/emit_publish.h"
#include "compiler/emit_deploy.h"
#include "compiler/emit_watch.h"
#include "compiler/emit_log.h"
#include "compiler/emit_utility.h"
#include "compiler/cast.h"

// scan
#include "compiler/scan.h"

// explain
#include "compiler/explain.h"
