//go:build !linux

package main

import "os"

func samePart(a, b os.FileInfo) bool { return false }
