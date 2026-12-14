//go:build !linux

package main

func lockClusterDirectory(string) (func(), error) { return nil, errClusterSync }
