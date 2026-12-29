package main

import "testing"

func TestValidateIntervals(t *testing.T) {
	cases := []struct {
		name  string
		items []bounds
		want  int64
		bad   bool
	}{
		{"multiple including empty", []bounds{{0, 0, 2}, {1, 3, 3}, {3, 7, 10}}, 5, false},
		{"all empty", []bounds{{0, 0, 0}, {1, 5, 5}}, 0, false},
		{"missing catalog", nil, 0, true},
		{"duplicate partition", []bounds{{0, 0, 1}, {0, 0, 1}}, 0, true},
		{"reversed bounds", []bounds{{0, 4, 3}}, 0, true},
		{"oversized partition", []bounds{{0, 0, maxRecords + 1}}, 0, true},
		{"oversized total", []bounds{{0, 0, maxRecords}, {1, 0, 1}}, 0, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := validateIntervals(tc.items)
			if (err != nil) != tc.bad || (!tc.bad && got != tc.want) {
				t.Fatalf("got %d, %v; want %d, bad=%v", got, err, tc.want, tc.bad)
			}
		})
	}
}
