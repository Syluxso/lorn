package lorn

import (
	_ "github.com/Syluxso/lorn/kafka"
	_ "github.com/Syluxso/lorn/sqlite"
)

func boolPtr(v bool) *bool { return &v }
