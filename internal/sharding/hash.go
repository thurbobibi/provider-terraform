/*
Copyright 2026 The Crossplane Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package sharding distributes reconciliation of resources across the
// replicas of the provider Deployment.
package sharding

import "hash/fnv"

// HashAndModulo hashes str using 32-bit FNV-1a and returns the hash modulo
// the supplied value. The result is always in [0, modulo). It returns -1 if
// modulo is not positive.
func HashAndModulo(str string, modulo int) int {
	if modulo < 1 {
		return -1
	}
	hasher := fnv.New32a()
	_, _ = hasher.Write([]byte(str)) // hash.Hash.Write never returns an error.
	// Widening uint32 to int64 is lossless, so the result is never negative,
	// even where int is 32 bits wide.
	return int(int64(hasher.Sum32()) % int64(modulo))
}
