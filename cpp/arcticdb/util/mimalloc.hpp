/* Copyright 2026 Man Group Operations Limited
 *
 * Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
 *
 * As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
 * will be governed by the Apache License, version 2.0.
 */

#pragma once

#ifdef ARCTICDB_USE_MIMALLOC
#ifdef _MSC_VER
#pragma warning(push, 0)
#endif
#include <mimalloc.h>
#ifdef _MSC_VER
#pragma warning(pop)
#endif
#endif
