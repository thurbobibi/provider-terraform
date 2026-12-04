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

package sharding

import (
	"fmt"
	"testing"
)

func TestHashAndModulo(t *testing.T) {
	cases := map[string]struct {
		reason string
		str    string
		modulo int
		want   int
	}{
		"EmptyString": {
			reason: "The FNV-1a hash of an empty string is the offset basis 2166136261.",
			str:    "",
			modulo: 10,
			want:   1,
		},
		"KnownValue": {
			reason: "The FNV-1a hash of \"a\" is 3826002220.",
			str:    "a",
			modulo: 7,
			want:   3826002220 % 7,
		},
		"ModuloOne": {
			reason: "Everything belongs to shard 0 when there is a single replica.",
			str:    "6b2f0a54-1c1e-4d4e-9d4b-8f7c1f0e2a11",
			modulo: 1,
			want:   0,
		},
		"ZeroModulo": {
			reason: "A zero modulo is invalid and must not panic.",
			str:    "a",
			modulo: 0,
			want:   -1,
		},
		"NegativeModulo": {
			reason: "A negative modulo is invalid.",
			str:    "a",
			modulo: -3,
			want:   -1,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			got := HashAndModulo(tc.str, tc.modulo)
			if got != tc.want {
				t.Errorf("\n%s\nHashAndModulo(%q, %d): want %d, got %d", tc.reason, tc.str, tc.modulo, tc.want, got)
			}
		})
	}
}

func TestHashAndModuloRange(t *testing.T) {
	const modulo = 3
	seen := make(map[int]bool)
	for i := range 1000 {
		got := HashAndModulo(fmt.Sprintf("workspace-%d", i), modulo)
		if got < 0 || got >= modulo {
			t.Fatalf("HashAndModulo(...): want result in [0, %d), got %d", modulo, got)
		}
		seen[got] = true
	}
	if len(seen) != modulo {
		t.Errorf("HashAndModulo(...): want all %d shards used across 1000 keys, got %d", modulo, len(seen))
	}
}
